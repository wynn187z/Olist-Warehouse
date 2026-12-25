"""Nạp batch dữ liệu theo watermark từ Postgres OLTP sang DWH raw.

Quy ước metadata batch:
- _op = 'r'
- _lsn = 0
- _ts_ms = thời điểm nạp (epoch ms)
- _kafka_topic = 'batch'
- _kafka_partition = 0
- _kafka_offset = tăng dần
"""

from __future__ import annotations

TABLES = [
    "sim_clock",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "sellers",
    "products",
    "geolocation",
    "product_category_name_translation",
]


def load_table_batch(table_name: str, watermark_col: str = "updated_at") -> None:
    """TODO: Đọc bản ghi mới >= watermark từ OLTP và insert ON CONFLICT DO NOTHING vào raw."""
    raise NotImplementedError(f"Batch loader not implemented yet for table: {table_name}")


def main() -> None:
    print(f"Batch load skeleton ready for {len(TABLES)} tables.")


if __name__ == "__main__":
    main()
