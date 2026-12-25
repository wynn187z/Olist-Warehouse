"""Nạp 9 file CSV Olist vào PostgreSQL OLTP bằng COPY.

Chạy:
    python -m ingestion.seed_oltp
    python -m ingestion.seed_oltp --data-dir data/raw --sim-now "2018-10-17 17:30:18"
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

import psycopg
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = ROOT_DIR / "data" / "raw"
UTF8_BOM = b"\xef\xbb\xbf"
COPY_CHUNK_SIZE = 1024 * 1024  # 1 MB


@dataclass(frozen=True)
class TableSpec:
    table: str
    csv_file: str
    columns: tuple[str, ...]
    expected_rows: int


TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        table="customers",
        csv_file="olist_customers_dataset.csv",
        columns=(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ),
        expected_rows=99_441,
    ),
    TableSpec(
        table="sellers",
        csv_file="olist_sellers_dataset.csv",
        columns=(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ),
        expected_rows=3_095,
    ),
    TableSpec(
        table="products",
        csv_file="olist_products_dataset.csv",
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
        ),
        expected_rows=32_951,
    ),
    TableSpec(
        table="product_category_name_translation",
        csv_file="product_category_name_translation.csv",
        columns=(
            "product_category_name",
            "product_category_name_english",
        ),
        expected_rows=71,
    ),
    TableSpec(
        table="orders",
        csv_file="olist_orders_dataset.csv",
        columns=(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ),
        expected_rows=99_441,
    ),
    TableSpec(
        table="order_items",
        csv_file="olist_order_items_dataset.csv",
        columns=(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ),
        expected_rows=112_650,
    ),
    TableSpec(
        table="order_payments",
        csv_file="olist_order_payments_dataset.csv",
        columns=(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ),
        expected_rows=103_886,
    ),
    TableSpec(
        table="order_reviews",
        csv_file="olist_order_reviews_dataset.csv",
        columns=(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ),
        expected_rows=99_224,
    ),
    TableSpec(
        table="geolocation",
        csv_file="olist_geolocation_dataset.csv",
        columns=(
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ),
        expected_rows=1_000_163,
    ),
)


def get_oltp_conn_kwargs() -> dict[str, str | int]:
    """Đọc cấu hình kết nối PostgreSQL OLTP từ biến môi trường / file .env."""
    load_dotenv(ROOT_DIR / ".env")
    return {
        "host": os.getenv("OLTP_DB_HOST", "localhost"),
        "port": int(os.getenv("OLTP_DB_PORT", "5433")),
        "dbname": os.getenv("OLTP_DB_NAME", "olist_oltp"),
        "user": os.getenv("OLTP_DB_USER", "olist_user"),
        "password": os.getenv("OLTP_DB_PASSWORD", ""),
    }


def _copy_csv(cur: psycopg.Cursor, spec: TableSpec, csv_path: Path) -> None:
    cols_sql = ", ".join(spec.columns)
    copy_sql = (
        f"COPY public.{spec.table} ({cols_sql}) "
        "FROM STDIN WITH (FORMAT csv, HEADER true, NULL '')"
    )
    with cur.copy(copy_sql) as copy, csv_path.open("rb") as fh:
        first_chunk = True
        while True:
            chunk = fh.read(COPY_CHUNK_SIZE)
            if not chunk:
                break
            if first_chunk and chunk.startswith(UTF8_BOM):
                chunk = chunk[len(UTF8_BOM) :]
            first_chunk = False
            copy.write(chunk)


def seed_oltp(
    data_dir: Path = RAW_DATA_DIR,
    sim_now: str | None = None,
    truncate: bool = True,
) -> int:
    """Nạp toàn bộ 9 CSV vào OLTP trong một transaction và đối chiếu số dòng."""
    missing = [spec.csv_file for spec in TABLE_SPECS if not (data_dir / spec.csv_file).exists()]
    if missing:
        print(f"Missing CSV files in {data_dir}:")
        for name in missing:
            print(f"  - {name}")
        return 1

    conn_kwargs = get_oltp_conn_kwargs()
    print(
        f"Connecting to OLTP Postgres at "
        f"{conn_kwargs['host']}:{conn_kwargs['port']}/{conn_kwargs['dbname']}..."
    )

    with psycopg.connect(**conn_kwargs) as conn:
        with conn.transaction(), conn.cursor() as cur:
            if truncate:
                table_list = ", ".join(f"public.{spec.table}" for spec in TABLE_SPECS)
                cur.execute(f"TRUNCATE TABLE {table_list};")
                print("Truncated 9 OLTP tables for idempotent reload.")

            for spec in TABLE_SPECS:
                csv_path = data_dir / spec.csv_file
                print(f"Loading public.{spec.table} <- {spec.csv_file}...")
                _copy_csv(cur, spec, csv_path)

            if sim_now:
                cur.execute(
                    "INSERT INTO public.sim_clock (id, sim_now) VALUES (1, %s::timestamp) "
                    "ON CONFLICT (id) DO UPDATE SET sim_now = EXCLUDED.sim_now;",
                    (sim_now,),
                )
            else:
                cur.execute(
                    "INSERT INTO public.sim_clock (id, sim_now) "
                    "SELECT 1, COALESCE(MAX(order_purchase_timestamp), TIMESTAMP '2016-09-01 00:00:00') "
                    "FROM public.orders "
                    "ON CONFLICT (id) DO UPDATE SET sim_now = EXCLUDED.sim_now;"
                )

        # Kiểm chứng số dòng thực tế sau khi commit
        mismatches = 0
        total_loaded = 0
        print("\nRow count verification:")
        with conn.cursor() as cur:
            for spec in TABLE_SPECS:
                cur.execute(f"SELECT COUNT(*) FROM public.{spec.table};")
                actual = int(cur.fetchone()[0])
                total_loaded += actual
                status = "OK" if actual == spec.expected_rows else "MISMATCH"
                if status != "OK":
                    mismatches += 1
                print(f"  - {spec.table:<34} {actual:>10,} / {spec.expected_rows:>10,} [{status}]")

            cur.execute("SELECT COUNT(*), MAX(sim_now) FROM public.sim_clock;")
            clock_cnt, clock_val = cur.fetchone()
            clock_status = "OK" if clock_cnt == 1 else "MISMATCH"
            if clock_status != "OK":
                mismatches += 1
            print(f"  - {'sim_clock':<34} {clock_cnt:>10,} / {1:>10,} [{clock_status}] (sim_now={clock_val})")

    print(f"\nTotal rows loaded (9 tables): {total_loaded:,}")
    if mismatches:
        print(f"FAILED: {mismatches} table(s) did not match expected row counts.")
        return 1

    print("SUCCESS: All OLTP tables and sim_clock verified.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Seed Olist CSV datasets into PostgreSQL OLTP.")
    parser.add_argument("--data-dir", type=Path, default=RAW_DATA_DIR, help="Directory with 9 Olist CSV files")
    parser.add_argument("--sim-now", type=str, default=None, help="Explicit sim_clock timestamp (YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--no-truncate", action="store_true", help="Do not truncate tables before COPY")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return seed_oltp(data_dir=args.data_dir, sim_now=args.sim_now, truncate=not args.no_truncate)


if __name__ == "__main__":
    raise SystemExit(main())
