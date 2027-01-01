"""Kafka CDC Consumer ghi dữ liệu từ Debezium vào Postgres DWH raw.

Nguyên tắc idempotency:
- Tắt enable_auto_commit.
- Bỏ qua tombstone event (value is None hoặc rỗng).
- Với _op = 'd', lấy khóa và dữ liệu từ `before` (dimension SCD2 gán updated_at = sim_now).
- Chuyển đổi timestamp epoch microseconds của Debezium sang ISO-8601/TIMESTAMP trước khi ghi raw.
- Ghi batch bằng INSERT ... ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING.
- Chỉ commit offset sau khi transaction ghi DWH thành công.

Chạy:
    python -m ingestion.kafka_consumer --tables orders --idle-timeout 5
    python -m ingestion.kafka_consumer --group-id olist-dwh-cdc-consumer
"""

from __future__ import annotations

import argparse
import json
import os
import selectors
import signal
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv
from kafka import KafkaConsumer

from ingestion.batch_load import (
    META_COLUMNS,
    TABLE_SPEC_MAP,
    TABLES,
    TableSpec,
    get_dwh_conn_kwargs,
)

ROOT_DIR = Path(__file__).resolve().parent.parent
TOPIC_PREFIX = "olist.public."
DEFAULT_GROUP_ID = "olist-dwh-cdc-consumer"
DEFAULT_BATCH_SIZE = 500
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

SCD2_DELETE_TABLES: frozenset[str] = frozenset({"sellers", "products"})

TIMESTAMP_COLUMNS: dict[str, frozenset[str]] = {
    "sim_clock": frozenset({"sim_now"}),
    "orders": frozenset(
        {
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "updated_at",
        }
    ),
    "order_items": frozenset({"shipping_limit_date", "updated_at"}),
    "order_payments": frozenset({"updated_at"}),
    "order_reviews": frozenset(
        {"review_creation_date", "review_answer_timestamp", "updated_at"}
    ),
    "customers": frozenset({"updated_at"}),
    "sellers": frozenset({"updated_at"}),
    "products": frozenset({"updated_at"}),
    "geolocation": frozenset({"updated_at"}),
    "product_category_name_translation": frozenset({"updated_at"}),
}


@dataclass(frozen=True)
class ParsedEvent:
    spec: TableSpec
    record: dict[str, Any]
    op: str
    lsn: int
    ts_ms: int
    topic: str
    partition: int
    offset: int


@dataclass
class ConsumerStats:
    polled: int = 0
    inserted: int = 0
    conflicts: int = 0
    tombstones: int = 0


class _SafeSelector(selectors.DefaultSelector):
    """Bọc DefaultSelector để tránh bug kafka-python-ng gọi unregister(fileobj) khi socket đã đóng."""

    def _purge_closed(self) -> None:
        for fd, key in list(self._fd_to_key.items()):
            try:
                is_closed = key.fileobj.fileno() < 0
            except (OSError, ValueError, AttributeError):
                is_closed = True
            if is_closed:
                super().unregister(fd)

    def unregister(self, fileobj: Any) -> selectors.SelectorKey | None:
        try:
            return super().unregister(fileobj)
        except ValueError:
            for fd, key in list(self._fd_to_key.items()):
                if key.fileobj is fileobj:
                    return super().unregister(fd)
            return None

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        self._purge_closed()
        if not self._fd_to_key:
            if timeout and timeout > 0:
                time.sleep(min(timeout, 0.05))
            return []
        ready = super().select(timeout)
        alive: list[tuple[selectors.SelectorKey, int]] = []
        for key, events in ready:
            try:
                is_closed = key.fileobj.fileno() < 0
            except (OSError, ValueError, AttributeError):
                is_closed = True
            if is_closed:
                super().unregister(key.fd)
            else:
                alive.append((key, events))
        return alive


def micros_to_iso(value: int | str | None) -> str | None:
    """Chuyển đổi Debezium epoch microseconds sang chuỗi timestamp UTC ISO-8601."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return (_EPOCH + timedelta(microseconds=int(value))).isoformat()


def _topic_to_table(topic: str) -> str | None:
    if topic.startswith(TOPIC_PREFIX):
        return topic[len(TOPIC_PREFIX) :]
    return None


def parse_debezium_message(
    topic: str,
    partition: int,
    offset: int,
    raw_value: bytes | None,
) -> ParsedEvent | None:
    """Giải mã một message Kafka từ Debezium; trả về None nếu là tombstone."""
    if raw_value is None or not raw_value.strip():
        return None

    table_name = _topic_to_table(topic)
    if table_name is None or table_name not in TABLE_SPEC_MAP:
        return None

    doc = json.loads(raw_value.decode("utf-8"))
    if doc is None:
        return None

    # Hỗ trợ cả schemas.enable=false (payload phẳng) và schemas.enable=true (doc["payload"])
    payload = doc.get("payload") if "payload" in doc and isinstance(doc.get("schema"), dict) else doc
    if not isinstance(payload, dict) or "op" not in payload:
        return None

    op = str(payload["op"])
    source = payload.get("source") or {}
    lsn = int(source.get("lsn") or 0)
    ts_ms = int(payload.get("ts_ms") or source.get("ts_ms") or 0)

    raw_row = payload.get("before") if op == "d" else payload.get("after")
    if not isinstance(raw_row, dict):
        return None

    spec = TABLE_SPEC_MAP[table_name]
    ts_cols = TIMESTAMP_COLUMNS.get(table_name, frozenset())
    record: dict[str, Any] = {}
    for col in spec.columns:
        val = raw_row.get(col)
        if col in ts_cols:
            val = micros_to_iso(val)
        record[col] = val

    return ParsedEvent(
        spec=spec,
        record=record,
        op=op,
        lsn=lsn,
        ts_ms=ts_ms,
        topic=topic,
        partition=partition,
        offset=offset,
    )


def _fetch_latest_sim_now(cur: psycopg.Cursor) -> Any:
    cur.execute(
        "SELECT sim_now FROM raw.sim_clock "
        "ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC LIMIT 1;"
    )
    row = cur.fetchone()
    return row[0] if row else None


def flush_batch(
    dwh_conn: psycopg.Connection,
    events: list[ParsedEvent],
) -> tuple[int, int]:
    """Ghi một batch CDC vào DWH raw trong 1 transaction (idempotent).

    Trả về (inserted, conflicts).
    """
    if not events:
        return 0, 0

    # Ghi sim_clock trước để mọi event DELETE SCD2 trong cùng batch đọc được sim_now mới nhất
    ordered_events = sorted(
        events,
        key=lambda ev: (0 if ev.spec.source_table == "sim_clock" else 1, ev.lsn, ev.offset),
    )

    inserted = 0
    conflicts = 0
    cached_sim_now: Any = None
    sim_now_loaded = False

    with dwh_conn.transaction(), dwh_conn.cursor() as cur:
        for ev in ordered_events:
            row_values = dict(ev.record)
            if ev.op == "d" and ev.spec.source_table in SCD2_DELETE_TABLES:
                if not sim_now_loaded:
                    cached_sim_now = _fetch_latest_sim_now(cur)
                    sim_now_loaded = True
                if cached_sim_now is not None:
                    row_values["updated_at"] = cached_sim_now

            all_cols = (*ev.spec.columns, *META_COLUMNS)
            cols_sql = ", ".join(all_cols)
            placeholders = ", ".join(["%s"] * len(all_cols))
            values = (
                *(row_values[c] for c in ev.spec.columns),
                ev.op,
                ev.lsn,
                ev.ts_ms,
                ev.topic,
                ev.partition,
                ev.offset,
            )
            cur.execute(
                f"INSERT INTO raw.{ev.spec.target_table} ({cols_sql}) "
                f"VALUES ({placeholders}) "
                "ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;",
                values,
            )
            if cur.rowcount == 1:
                inserted += 1
            else:
                conflicts += 1

    return inserted, conflicts


def run_consumer(
    table_names: list[str] | None = None,
    *,
    group_id: str = DEFAULT_GROUP_ID,
    bootstrap_servers: str = "localhost:9092",
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_messages: int | None = None,
    idle_timeout: float = 0.0,
) -> int:
    """Chạy vòng lặp đọc Kafka theo batch, ghi DWH idempotent và commit offset thủ công."""
    selected = table_names if table_names else TABLES
    invalid = [name for name in selected if name not in TABLE_SPEC_MAP]
    if invalid:
        print(f"ERROR: Unknown table name(s): {', '.join(invalid)}", file=sys.stderr)
        print(f"Valid tables: {', '.join(TABLES)}", file=sys.stderr)
        return 1

    topics = [f"{TOPIC_PREFIX}{name}" for name in selected]
    dwh_kwargs = get_dwh_conn_kwargs()
    stats = ConsumerStats()
    stop_requested = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    print(f"Kafka bootstrap : {bootstrap_servers}")
    print(f"Consumer group  : {group_id}")
    print(f"Target DWH      : {dwh_kwargs['host']}:{dwh_kwargs['port']}/{dwh_kwargs['dbname']}")
    print(f"Topics ({len(topics):>2})     : {', '.join(topics)}")

    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=batch_size,
        consumer_timeout_ms=1000,
        selector=_SafeSelector,
    )

    last_message_at = time.monotonic()
    try:
        with psycopg.connect(**dwh_kwargs, autocommit=True) as dwh_conn:
            while not stop_requested:
                remaining = None if max_messages is None else max_messages - stats.polled
                if remaining is not None and remaining <= 0:
                    break

                poll_limit = batch_size if remaining is None else min(batch_size, remaining)
                polled_map = consumer.poll(timeout_ms=1000, max_records=poll_limit)
                if not polled_map:
                    if idle_timeout > 0 and (time.monotonic() - last_message_at) >= idle_timeout:
                        break
                    continue

                last_message_at = time.monotonic()
                events: list[ParsedEvent] = []
                batch_polled = 0

                for messages in polled_map.values():
                    for msg in messages:
                        batch_polled += 1
                        stats.polled += 1
                        parsed = parse_debezium_message(
                            msg.topic,
                            msg.partition,
                            msg.offset,
                            msg.value,
                        )
                        if parsed is None:
                            stats.tombstones += 1
                        else:
                            events.append(parsed)

                if events:
                    ins, conf = flush_batch(dwh_conn, events)
                    stats.inserted += ins
                    stats.conflicts += conf

                # Chỉ commit offset SAU KHI transaction DWH đã commit thành công
                consumer.commit()

                if batch_polled > 0:
                    print(
                        f"Committed batch: polled={batch_polled} "
                        f"inserted={stats.inserted} conflicts={stats.conflicts} "
                        f"tombstones={stats.tombstones}"
                    )
    except KeyboardInterrupt:
        print("\nInterrupted; shutting down cleanly.")
    finally:
        consumer.close()

    print("\nCDC consumer summary:")
    print(f"  polled     : {stats.polled}")
    print(f"  inserted   : {stats.inserted}")
    print(f"  conflicts  : {stats.conflicts}")
    print(f"  tombstones : {stats.tombstones}")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Idempotent Debezium Kafka CDC consumer writing to Postgres DWH raw."
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of table names to consume (defaults to all 10 tables).",
    )
    parser.add_argument(
        "--group-id",
        default=DEFAULT_GROUP_ID,
        help=f"Kafka consumer group id (default: {DEFAULT_GROUP_ID}).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Kafka bootstrap servers (defaults to KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Maximum records polled per commit batch (default: {DEFAULT_BATCH_SIZE}).",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Optional limit of messages to poll before exiting.",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=0.0,
        help="Exit cleanly after N idle seconds with no new messages (0 = run continuously).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    load_dotenv(ROOT_DIR / ".env")
    bootstrap = args.bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092"
    return run_consumer(
        table_names=args.tables,
        group_id=args.group_id,
        bootstrap_servers=bootstrap,
        batch_size=args.batch_size,
        max_messages=args.max_messages,
        idle_timeout=args.idle_timeout,
    )


if __name__ == "__main__":
    raise SystemExit(main())
