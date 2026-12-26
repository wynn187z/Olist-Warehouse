"""Nạp batch dữ liệu theo watermark từ Postgres OLTP sang DWH raw.

Quy ước metadata batch:
- _op = 'r'
- _lsn = 0
- _ts_ms = thời điểm nạp (epoch ms)
- _kafka_topic = 'batch'
- _kafka_partition = 0
- _kafka_offset = tăng dần

Chạy:
    python -m ingestion.batch_load
    python -m ingestion.batch_load --tables orders order_items
    python -m ingestion.batch_load --full-reload
"""

from __future__ import annotations

import argparse
import os
import time
from dataclasses import dataclass
from pathlib import Path

import psycopg
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
BATCH_TOPIC = "batch"
BATCH_PARTITION = 0
BATCH_OP = "r"
BATCH_LSN = 0
DEFAULT_BATCH_SIZE = 50_000
META_COLUMNS: tuple[str, ...] = (
    "_op",
    "_lsn",
    "_ts_ms",
    "_kafka_topic",
    "_kafka_partition",
    "_kafka_offset",
)


@dataclass(frozen=True)
class TableSpec:
    source_table: str
    target_table: str
    columns: tuple[str, ...]
    watermark_col: str = "updated_at"


TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        source_table="sim_clock",
        target_table="sim_clock",
        columns=("id", "sim_now"),
        watermark_col="sim_now",
    ),
    TableSpec(
        source_table="orders",
        target_table="raw_orders",
        columns=(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="order_items",
        target_table="raw_order_items",
        columns=(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="order_payments",
        target_table="raw_order_payments",
        columns=(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="order_reviews",
        target_table="raw_order_reviews",
        columns=(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="customers",
        target_table="raw_customers",
        columns=(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="sellers",
        target_table="raw_sellers",
        columns=(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="products",
        target_table="raw_products",
        columns=(
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="geolocation",
        target_table="raw_geolocation",
        columns=(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
            "updated_at",
        ),
    ),
    TableSpec(
        source_table="product_category_name_translation",
        target_table="raw_product_category_name_translation",
        columns=(
            "product_category_name",
            "product_category_name_english",
            "updated_at",
        ),
    ),
)

TABLE_SPEC_MAP: dict[str, TableSpec] = {spec.source_table: spec for spec in TABLE_SPECS}
TABLES: list[str] = [spec.source_table for spec in TABLE_SPECS]


def _get_conn_kwargs(prefix: str, default_port: str, default_db: str, default_user: str) -> dict[str, str | int]:
    load_dotenv(ROOT_DIR / ".env")
    return {
        "host": os.getenv(f"{prefix}_DB_HOST", "localhost"),
        "port": int(os.getenv(f"{prefix}_DB_PORT", default_port)),
        "dbname": os.getenv(f"{prefix}_DB_NAME", default_db),
        "user": os.getenv(f"{prefix}_DB_USER", default_user),
        "password": os.getenv(f"{prefix}_DB_PASSWORD", ""),
    }


def get_oltp_conn_kwargs() -> dict[str, str | int]:
    """Đọc cấu hình kết nối PostgreSQL OLTP từ .env."""
    return _get_conn_kwargs("OLTP", "5433", "olist_oltp", "olist_user")


def get_dwh_conn_kwargs() -> dict[str, str | int]:
    """Đọc cấu hình kết nối PostgreSQL DWH từ .env."""
    return _get_conn_kwargs("DWH", "5434", "olist_dwh", "dwh_user")


def load_table_batch(
    oltp_conn: psycopg.Connection,
    dwh_conn: psycopg.Connection,
    spec: TableSpec,
    *,
    full_reload: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Đọc bản ghi mới hơn watermark từ OLTP và nạp idempotent vào DWH raw."""
    cols_sql = ", ".join(spec.columns)
    all_cols_sql = ", ".join((*spec.columns, *META_COLUMNS))
    ts_ms = int(time.time() * 1000)

    with dwh_conn.transaction(), dwh_conn.cursor() as dwh_cur:
        if full_reload:
            dwh_cur.execute(f"TRUNCATE TABLE raw.{spec.target_table};")

        dwh_cur.execute(
            f"SELECT MAX({spec.watermark_col}), COALESCE(MAX(_kafka_offset), 0) "
            f"FROM raw.{spec.target_table} "
            "WHERE _kafka_topic = %s AND _kafka_partition = %s;",
            (BATCH_TOPIC, BATCH_PARTITION),
        )
        last_watermark, last_offset = dwh_cur.fetchone()

        if last_watermark is None:
            select_sql = f"SELECT {cols_sql} FROM public.{spec.source_table} ORDER BY {spec.watermark_col};"
            params: tuple[object, ...] = ()
        else:
            select_sql = (
                f"SELECT {cols_sql} FROM public.{spec.source_table} "
                f"WHERE {spec.watermark_col} > %s ORDER BY {spec.watermark_col};"
            )
            params = (last_watermark,)

        next_offset = int(last_offset) + 1
        rows_read = 0

        # Server-side cursor tránh nạp toàn bộ 1M dòng geolocation vào RAM một lần
        with oltp_conn.cursor(name=f"batch_cur_{spec.source_table}") as src_cur:
            src_cur.itersize = batch_size
            src_cur.execute(select_sql, params)
            first_chunk = src_cur.fetchmany(batch_size)
            if not first_chunk:
                return 0

            dwh_cur.execute("DROP TABLE IF EXISTS pg_temp.tmp_batch;")
            dwh_cur.execute(
                f"CREATE TEMP TABLE tmp_batch (LIKE raw.{spec.target_table} INCLUDING DEFAULTS) ON COMMIT DROP;"
            )
            copy_sql = f"COPY tmp_batch ({all_cols_sql}) FROM STDIN"
            with dwh_cur.copy(copy_sql) as copy:
                chunk = first_chunk
                while chunk:
                    for row in chunk:
                        copy.write_row(
                            (
                                *row,
                                BATCH_OP,
                                BATCH_LSN,
                                ts_ms,
                                BATCH_TOPIC,
                                BATCH_PARTITION,
                                next_offset,
                            )
                        )
                        next_offset += 1
                        rows_read += 1
                    chunk = src_cur.fetchmany(batch_size)

        dwh_cur.execute(
            f"INSERT INTO raw.{spec.target_table} ({all_cols_sql}) "
            f"SELECT {all_cols_sql} FROM tmp_batch "
            "ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;"
        )
        return int(dwh_cur.rowcount) if dwh_cur.rowcount >= 0 else rows_read


def run_batch_load(
    table_names: list[str] | None = None,
    *,
    full_reload: bool = False,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Chạy nạp batch cho danh sách bảng và đối chiếu số dòng giữa OLTP và DWH."""
    selected_names = table_names if table_names else TABLES
    invalid = [name for name in selected_names if name not in TABLE_SPEC_MAP]
    if invalid:
        print(f"Unknown table name(s): {', '.join(invalid)}")
        print(f"Valid tables: {', '.join(TABLES)}")
        return 1

    specs = [TABLE_SPEC_MAP[name] for name in selected_names]
    oltp_kwargs = get_oltp_conn_kwargs()
    dwh_kwargs = get_dwh_conn_kwargs()

    print(
        f"Source OLTP: {oltp_kwargs['host']}:{oltp_kwargs['port']}/{oltp_kwargs['dbname']}"
    )
    print(
        f"Target DWH : {dwh_kwargs['host']}:{dwh_kwargs['port']}/{dwh_kwargs['dbname']}"
    )
    print(
        f"Mode       : {'full-reload' if full_reload else 'incremental watermark'} "
        f"(batch_size={batch_size:,})"
    )

    mismatches = 0
    total_inserted = 0

    with psycopg.connect(**oltp_kwargs) as oltp_conn, psycopg.connect(
        **dwh_kwargs, autocommit=True
    ) as dwh_conn:
        print("\nBatch load & row count verification:")
        print(f"  {'Table':<35} {'Inserted':>10} {'OLTP':>10} {'DWH raw':>10}  Status")
        print("  " + "-" * 78)

        for spec in specs:
            inserted = load_table_batch(
                oltp_conn,
                dwh_conn,
                spec,
                full_reload=full_reload,
                batch_size=batch_size,
            )
            total_inserted += inserted

            with oltp_conn.cursor() as src_cur, dwh_conn.cursor() as dwh_cur:
                src_cur.execute(f"SELECT COUNT(*) FROM public.{spec.source_table};")
                oltp_cnt = int(src_cur.fetchone()[0])
                dwh_cur.execute(f"SELECT COUNT(*) FROM raw.{spec.target_table};")
                dwh_cnt = int(dwh_cur.fetchone()[0])

            status = "OK" if oltp_cnt == dwh_cnt else "MISMATCH"
            if status != "OK":
                mismatches += 1
            print(
                f"  {spec.source_table:<35} {inserted:>10,} {oltp_cnt:>10,} {dwh_cnt:>10,}  [{status}]"
            )

    print(f"\nTotal inserted rows: {total_inserted:,}")
    if mismatches:
        print(f"FAILED: {mismatches} table(s) have row count mismatch between OLTP and DWH raw.")
        return 1

    print("SUCCESS: All selected tables match OLTP row counts.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Batch load Olist tables + sim_clock from Postgres OLTP to DWH raw by watermark."
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of table names to load (defaults to all 10 tables).",
    )
    parser.add_argument(
        "--full-reload",
        action="store_true",
        help="Truncate target raw tables before reloading from OLTP.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"Number of rows fetched per batch (default: {DEFAULT_BATCH_SIZE}).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return run_batch_load(
        table_names=args.tables,
        full_reload=args.full_reload,
        batch_size=args.batch_size,
    )


if __name__ == "__main__":
    raise SystemExit(main())
