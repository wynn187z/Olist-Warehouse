"""Simulator mô phỏng hệ thống OLTP đang chạy và đồng hồ sim_clock.

6 kịch bản dự kiến:
1. Đơn mới (phát lại theo order_purchase_timestamp)
2. Đổi trạng thái (update tuần tự theo mốc thời gian)
3. Đến trễ (trì hoãn toàn bộ đơn mới hoặc giữ message 1-3 ngày ở Kafka/Consumer)
4. Trùng (gửi lại một phần message Kafka với offset mới)
5. Xóa (ưu tiên bảng orders/order_items; dimension gán updated_at = sim_now)
6. Đổi thuộc tính (seller_city, product_category_name cho SCD2)
"""

from __future__ import annotations

import argparse
import random


def advance_sim_clock() -> None:
    """TODO: Cập nhật sim_clock(sim_now) ở OLTP (chỉ 1 dòng duy nhất id = 1)."""


def run_simulation(seed: int) -> None:
    """TODO: Phát lại sự kiện với seed cố định để có thể tái lập."""
    rng = random.Random(seed)
    print(f"Simulator skeleton initialized with seed={seed} (sample={rng.random():.6f}).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Olist OLTP event simulator")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducible runs")
    args = parser.parse_args()
    run_simulation(args.seed)


if __name__ == "__main__":
    main()
