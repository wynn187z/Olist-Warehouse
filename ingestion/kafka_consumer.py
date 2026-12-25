"""Kafka CDC Consumer ghi dữ liệu từ Debezium vào Postgres DWH raw.

Nguyên tắc idempotency:
- Tắt enable.auto.commit.
- Bỏ qua tombstone event (value is None).
- Với _op = 'd', lấy khóa và dữ liệu từ `before` (dimension SCD2 gán updated_at = sim_now).
- Chuyển đổi timestamp epoch microseconds của Debezium sang ISO-8601/TIMESTAMP trước khi ghi raw.
- Ghi batch bằng INSERT ... ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING.
- Chỉ commit offset sau khi transaction ghi DWH thành công.
"""

from __future__ import annotations

from datetime import datetime, timezone


def micros_to_iso(value: int | None) -> str | None:
    """Chuyển đổi Debezium epoch microseconds sang chuỗi timestamp UTC ISO-8601."""
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1_000_000, tz=timezone.utc).isoformat()


def run_consumer(topics: list[str]) -> None:
    """TODO: Triển khai vòng lặp đọc batch, bỏ tombstone, ghi DWH và commit offset thủ công."""
    raise NotImplementedError(f"Kafka consumer not implemented yet for topics: {topics}")


def main() -> None:
    print("Kafka CDC consumer skeleton ready.")


if __name__ == "__main__":
    main()
