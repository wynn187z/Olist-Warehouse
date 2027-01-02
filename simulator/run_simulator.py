"""Simulator mô phỏng hệ thống OLTP đang chạy và đồng hồ sim_clock cho 6 kịch bản CDC.

Toàn bộ bản ghi mô phỏng dùng tiền tố `sim_s{seed}_` để không chạm vào dữ liệu Olist gốc.

6 kịch bản:
1. insert    : Đơn mới kèm item, payment, review (phát theo sim_clock).
2. update    : Chuyển trạng thái tuần tự created -> approved -> shipped -> delivered.
3. late      : Đơn đến trễ (order_purchase_timestamp lùi 2 ngày so với sim_now).
4. duplicate : Gửi lại 1 payload Debezium lên Kafka topic olist.public.orders với offset mới.
5. delete    : Xóa đơn/item và xóa 1 seller SCD2 (giữ lịch sử cho đơn mua trước khi xóa).
6. scd2      : Đổi thuộc tính seller_city và product_category_name để kiểm chứng point-in-time join.

Chạy:
    python -m simulator.run_simulator --seed 42 --scenario all
    python -m simulator.run_simulator --seed 42 --scenario cleanup  (hoặc dùng --cleanup)
"""

from __future__ import annotations

import argparse
import json
import os
import random
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from kafka import KafkaProducer

from ingestion.batch_load import get_oltp_conn_kwargs
from ingestion.kafka_consumer import _SafeSelector

ROOT_DIR = Path(__file__).resolve().parent.parent
ORIG_SIM_NOW = datetime(2018, 10, 17, 17, 30, 18)
T0 = datetime(2018, 10, 18, 9, 0, 0)
T1 = datetime(2018, 10, 18, 10, 0, 0)
T2 = datetime(2018, 10, 19, 14, 0, 0)
T3 = datetime(2018, 10, 20, 10, 0, 0)
T4 = datetime(2018, 10, 21, 10, 0, 0)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _prefix(seed: int) -> str:
    return f"sim_s{seed}_"


def _to_micros(dt: datetime) -> int:
    aware = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return int((aware - _EPOCH).total_seconds() * 1_000_000)


def _sleep(delay: float) -> None:
    if delay > 0:
        time.sleep(delay)


def advance_sim_clock(conn: psycopg.Connection, sim_now: datetime, delay: float = 0.0) -> None:
    """Cập nhật sim_clock(sim_now) ở OLTP (chỉ 1 dòng duy nhất id = 1) và commit ngay."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.sim_clock (id, sim_now) VALUES (1, %s) "
            "ON CONFLICT (id) DO UPDATE SET sim_now = EXCLUDED.sim_now;",
            (sim_now,),
        )
    conn.commit()
    print(f"[sim_clock] -> {sim_now.isoformat(sep=' ')}")
    _sleep(delay)


def _ensure_base_entities(
    conn: psycopg.Connection,
    seed: int,
    rng: random.Random,
    delay: float,
) -> dict[str, str]:
    p = _prefix(seed)
    ids = {
        "customer_id": f"{p}cust_01",
        "customer_unique_id": f"{p}cust_uniq_01",
        "seller_scd2": f"{p}seller_scd2",
        "seller_del": f"{p}seller_del",
        "product_scd2": f"{p}prod_scd2",
        "category": f"sim_cat_s{seed}",
        "order_insert": f"{p}order_insert",
        "order_update": f"{p}order_update",
        "order_late": f"{p}order_late",
        "order_delete": f"{p}order_delete",
        "order_before_seller_del": f"{p}order_before_seller_del",
        "order_scd2_v1": f"{p}order_scd2_v1",
        "order_scd2_v2": f"{p}order_scd2_v2",
        "review_insert": f"{p}rev_insert",
        "review_update": f"{p}rev_update",
        "review_delete": f"{p}rev_delete",
    }
    zip_prefix = "01001"
    lat_jitter = round(-23.5505 + rng.uniform(-0.001, 0.001), 6)
    lng_jitter = round(-46.6333 + rng.uniform(-0.001, 0.001), 6)

    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.customers "
            "(customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (customer_id) DO NOTHING;",
            (ids["customer_id"], ids["customer_unique_id"], zip_prefix, "sao paulo", "SP", T0),
        )
        cur.execute(
            "INSERT INTO public.sellers "
            "(seller_id, seller_zip_code_prefix, seller_city, seller_state, updated_at) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (seller_id) DO NOTHING;",
            (ids["seller_scd2"], "01001", "sao paulo", "SP", T0),
        )
        cur.execute(
            "INSERT INTO public.sellers "
            "(seller_id, seller_zip_code_prefix, seller_city, seller_state, updated_at) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (seller_id) DO NOTHING;",
            (ids["seller_del"], "20040", "rio de janeiro", "RJ", T0),
        )
        cur.execute(
            "INSERT INTO public.products "
            "(product_id, product_category_name, product_name_lenght, product_description_lenght, "
            "product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (product_id) DO NOTHING;",
            (
                ids["product_scd2"],
                "beleza_saude",
                45,
                220,
                2,
                Decimal("500.00"),
                Decimal("20.00"),
                Decimal("10.00"),
                Decimal("15.00"),
                T0,
            ),
        )
        cur.execute(
            "INSERT INTO public.product_category_name_translation "
            "(product_category_name, product_category_name_english, updated_at) "
            "VALUES (%s, %s, %s) "
            "ON CONFLICT (product_category_name) DO NOTHING;",
            (ids["category"], f"simulated_category_s{seed}", T0),
        )
        cur.execute(
            "DELETE FROM public.geolocation WHERE geolocation_city = %s;",
            (f"sim_city_s{seed}",),
        )
        cur.execute(
            "INSERT INTO public.geolocation "
            "(geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s);",
            (zip_prefix, lat_jitter, lng_jitter, f"sim_city_s{seed}", "SP", T0),
        )
    conn.commit()
    print(f"[base] ensured seed={seed} entities at {T0.isoformat(sep=' ')}")
    _sleep(delay)
    return ids


def _insert_order_bundle(
    conn: psycopg.Connection,
    *,
    order_id: str,
    customer_id: str,
    seller_id: str,
    product_id: str,
    order_status: str,
    purchase_ts: datetime,
    updated_at: datetime,
    price: Decimal,
    freight: Decimal,
    approved_at: datetime | None = None,
    carrier_dt: datetime | None = None,
    delivered_dt: datetime | None = None,
    estimated_dt: datetime | None = None,
    review_id: str | None = None,
    review_score: int = 5,
    delay: float = 0.0,
) -> None:
    est = estimated_dt or (purchase_ts + timedelta(days=10))
    total_pay = price + freight
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.orders "
            "(order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, "
            "order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (order_id) DO NOTHING;",
            (
                order_id,
                customer_id,
                order_status,
                purchase_ts,
                approved_at,
                carrier_dt,
                delivered_dt,
                est,
                updated_at,
            ),
        )
        cur.execute(
            "INSERT INTO public.order_items "
            "(order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value, updated_at) "
            "VALUES (%s, 1, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (order_id, order_item_id) DO NOTHING;",
            (order_id, product_id, seller_id, purchase_ts + timedelta(days=3), price, freight, updated_at),
        )
        cur.execute(
            "INSERT INTO public.order_payments "
            "(order_id, payment_sequential, payment_type, payment_installments, payment_value, updated_at) "
            "VALUES (%s, 1, 'credit_card', 1, %s, %s) "
            "ON CONFLICT (order_id, payment_sequential) DO NOTHING;",
            (order_id, total_pay, updated_at),
        )
        if review_id is not None:
            cur.execute(
                "INSERT INTO public.order_reviews "
                "(review_id, order_id, review_score, review_comment_title, review_comment_message, "
                "review_creation_date, review_answer_timestamp, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (review_id, order_id) DO NOTHING;",
                (
                    review_id,
                    order_id,
                    review_score,
                    "Simulator review",
                    "Automated CDC scenario test",
                    updated_at,
                    updated_at + timedelta(hours=1),
                    updated_at,
                ),
            )
    conn.commit()
    _sleep(delay)


def _send_duplicate_order_event(
    bootstrap_servers: str,
    order_id: str,
    customer_id: str,
    purchase_ts: datetime,
    updated_at: datetime,
) -> None:
    payload = {
        "before": None,
        "after": {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_status": "created",
            "order_purchase_timestamp": _to_micros(purchase_ts),
            "order_approved_at": None,
            "order_delivered_carrier_date": None,
            "order_delivered_customer_date": None,
            "order_estimated_delivery_date": _to_micros(purchase_ts + timedelta(days=10)),
            "updated_at": _to_micros(updated_at),
        },
        "source": {
            "connector": "postgresql",
            "name": "olist",
            "db": "olist_oltp",
            "schema": "public",
            "table": "orders",
            "lsn": 1,
            "ts_ms": int(time.time() * 1000),
        },
        "op": "c",
        "ts_ms": int(time.time() * 1000),
    }
    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        selector=_SafeSelector,
    )
    try:
        future = producer.send("olist.public.orders", value=payload)
        meta = future.get(timeout=10)
        producer.flush(timeout=10)
        print(
            f"[duplicate] sent replay for {order_id} to {meta.topic} "
            f"(partition={meta.partition}, offset={meta.offset})"
        )
    finally:
        producer.close()


def cleanup_simulation(conn: psycopg.Connection, seed: int) -> None:
    """Xóa toàn bộ bản ghi mô phỏng của seed khỏi OLTP và khôi phục sim_clock gốc."""
    like_pat = f"{_prefix(seed)}%"
    with conn.cursor() as cur:
        cur.execute("DELETE FROM public.order_reviews WHERE order_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.order_payments WHERE order_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.order_items WHERE order_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.orders WHERE order_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.customers WHERE customer_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.sellers WHERE seller_id LIKE %s;", (like_pat,))
        cur.execute("DELETE FROM public.products WHERE product_id LIKE %s;", (like_pat,))
        cur.execute(
            "DELETE FROM public.product_category_name_translation WHERE product_category_name = %s;",
            (f"sim_cat_s{seed}",),
        )
        cur.execute(
            "DELETE FROM public.geolocation WHERE geolocation_city = %s;",
            (f"sim_city_s{seed}",),
        )
        cur.execute(
            "UPDATE public.sim_clock SET sim_now = %s WHERE id = 1;",
            (ORIG_SIM_NOW,),
        )
    conn.commit()
    print(f"[cleanup] removed {like_pat} from OLTP and reset sim_clock={ORIG_SIM_NOW}")


def run_simulation(
    seed: int = 42,
    scenario: str = "all",
    *,
    bootstrap_servers: str = "localhost:9092",
    delay: float = 0.2,
    cleanup: bool = False,
) -> int:
    """Phát lại sự kiện CDC theo seed cố định để có thể tái lập."""
    rng = random.Random(seed)
    oltp_kwargs = get_oltp_conn_kwargs()
    print(f"Simulator OLTP  : {oltp_kwargs['host']}:{oltp_kwargs['port']}/{oltp_kwargs['dbname']}")
    print(f"Seed / Scenario : {seed} / {'cleanup' if cleanup else scenario}")

    with psycopg.connect(**oltp_kwargs) as conn:
        if cleanup:
            cleanup_simulation(conn, seed)
            return 0

        run_all = scenario == "all"
        ids = _ensure_base_entities(conn, seed, rng, delay)

        if run_all or scenario in {"insert", "update", "delete", "scd2", "duplicate"}:
            advance_sim_clock(conn, T1, delay)

        if run_all or scenario in {"insert", "duplicate"}:
            _insert_order_bundle(
                conn,
                order_id=ids["order_insert"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="created",
                purchase_ts=T1,
                updated_at=T1,
                price=Decimal("100.00"),
                freight=Decimal("15.00"),
                review_id=ids["review_insert"],
                review_score=5,
                delay=delay,
            )
            print(f"[insert] created {ids['order_insert']} (price=100.00, freight=15.00)")

        if run_all or scenario == "update":
            _insert_order_bundle(
                conn,
                order_id=ids["order_update"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="created",
                purchase_ts=T1,
                updated_at=T1,
                price=Decimal("200.00"),
                freight=Decimal("20.00"),
                delay=delay,
            )

        if run_all or scenario == "delete":
            _insert_order_bundle(
                conn,
                order_id=ids["order_delete"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="processing",
                purchase_ts=T1,
                updated_at=T1,
                price=Decimal("80.00"),
                freight=Decimal("10.00"),
                review_id=ids["review_delete"],
                review_score=2,
                delay=delay,
            )
            _insert_order_bundle(
                conn,
                order_id=ids["order_before_seller_del"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_del"],
                product_id=ids["product_scd2"],
                order_status="delivered",
                purchase_ts=T1 + timedelta(minutes=30),
                approved_at=T1 + timedelta(hours=1),
                carrier_dt=T1 + timedelta(hours=3),
                delivered_dt=T1 + timedelta(hours=6),
                updated_at=T1 + timedelta(hours=6),
                price=Decimal("120.00"),
                freight=Decimal("12.00"),
                delay=delay,
            )

        if run_all or scenario == "scd2":
            _insert_order_bundle(
                conn,
                order_id=ids["order_scd2_v1"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="delivered",
                purchase_ts=T1 + timedelta(hours=1),
                approved_at=T1 + timedelta(hours=2),
                carrier_dt=T1 + timedelta(hours=4),
                delivered_dt=T1 + timedelta(hours=8),
                updated_at=T1 + timedelta(hours=8),
                price=Decimal("150.00"),
                freight=Decimal("18.00"),
                delay=delay,
            )
            print(f"[scd2] created v1 order {ids['order_scd2_v1']} before attribute change")

        if run_all or scenario == "update":
            advance_sim_clock(conn, T2, delay)
            steps = [
                ("approved", T1 + timedelta(hours=2), None, None, T2 - timedelta(hours=6)),
                ("shipped", T1 + timedelta(hours=2), T1 + timedelta(hours=10), None, T2 - timedelta(hours=3)),
                ("delivered", T1 + timedelta(hours=2), T1 + timedelta(hours=10), T2, T2),
            ]
            with conn.cursor() as cur:
                for status, approved_at, carrier_dt, delivered_dt, upd_at in steps:
                    cur.execute(
                        "UPDATE public.orders "
                        "SET order_status = %s, order_approved_at = %s, "
                        "order_delivered_carrier_date = %s, order_delivered_customer_date = %s, "
                        "updated_at = %s WHERE order_id = %s;",
                        (status, approved_at, carrier_dt, delivered_dt, upd_at, ids["order_update"]),
                    )
                    conn.commit()
                    _sleep(delay)
                cur.execute(
                    "INSERT INTO public.order_reviews "
                    "(review_id, order_id, review_score, review_comment_title, review_comment_message, "
                    "review_creation_date, review_answer_timestamp, updated_at) "
                    "VALUES (%s, %s, 5, 'Updated order review', 'Delivered on time', %s, %s, %s) "
                    "ON CONFLICT (review_id, order_id) DO NOTHING;",
                    (ids["review_update"], ids["order_update"], T2, T2 + timedelta(hours=1), T2),
                )
            conn.commit()
            print(f"[update] transitioned {ids['order_update']} -> approved -> shipped -> delivered")

        if run_all or scenario == "scd2":
            advance_sim_clock(conn, T3, delay)
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE public.sellers "
                    "SET seller_city = 'campinas', seller_zip_code_prefix = '13010', updated_at = %s "
                    "WHERE seller_id = %s;",
                    (T3, ids["seller_scd2"]),
                )
                cur.execute(
                    "UPDATE public.products "
                    "SET product_category_name = 'esporte_lazer', product_weight_g = %s, updated_at = %s "
                    "WHERE product_id = %s;",
                    (Decimal("650.00"), T3, ids["product_scd2"]),
                )
            conn.commit()
            _sleep(delay)
            _insert_order_bundle(
                conn,
                order_id=ids["order_scd2_v2"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="delivered",
                purchase_ts=T3 + timedelta(hours=1),
                approved_at=T3 + timedelta(hours=2),
                carrier_dt=T3 + timedelta(hours=4),
                delivered_dt=T3 + timedelta(hours=8),
                updated_at=T3 + timedelta(hours=8),
                price=Decimal("250.00"),
                freight=Decimal("25.00"),
                delay=delay,
            )
            print(f"[scd2] updated seller/product at {T3} and created v2 order {ids['order_scd2_v2']}")

        if run_all or scenario in {"late", "delete"}:
            advance_sim_clock(conn, T4, delay)

        if run_all or scenario == "late":
            late_purchase = T4 - timedelta(days=2) - timedelta(hours=2)
            _insert_order_bundle(
                conn,
                order_id=ids["order_late"],
                customer_id=ids["customer_id"],
                seller_id=ids["seller_scd2"],
                product_id=ids["product_scd2"],
                order_status="approved",
                purchase_ts=late_purchase,
                approved_at=late_purchase + timedelta(hours=1),
                updated_at=T4,
                price=Decimal("90.00"),
                freight=Decimal("10.00"),
                delay=delay,
            )
            print(f"[late] inserted {ids['order_late']} (purchase={late_purchase}, arrived={T4})")

        if run_all or scenario == "delete":
            with conn.cursor() as cur:
                cur.execute("DELETE FROM public.order_items WHERE order_id = %s;", (ids["order_delete"],))
                cur.execute("DELETE FROM public.orders WHERE order_id = %s;", (ids["order_delete"],))
                cur.execute("DELETE FROM public.sellers WHERE seller_id = %s;", (ids["seller_del"],))
            conn.commit()
            _sleep(delay)
            print(f"[delete] deleted {ids['order_delete']} (order+item) and {ids['seller_del']}")

    if run_all or scenario == "duplicate":
        _send_duplicate_order_event(
            bootstrap_servers=bootstrap_servers,
            order_id=ids["order_insert"],
            customer_id=ids["customer_id"],
            purchase_ts=T1,
            updated_at=T1,
        )

    print("\nSUCCESS: Simulation completed.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Olist OLTP event simulator for CDC testing")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducible runs")
    parser.add_argument(
        "--scenario",
        choices=("all", "insert", "update", "late", "duplicate", "delete", "scd2"),
        default="all",
        help="Scenario to run (default: all).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Kafka bootstrap servers for duplicate replay (default: KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.2,
        help="Seconds to pause between steps so WAL/LSN order stays distinct (default: 0.2).",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Delete simulated records for --seed from OLTP and reset sim_clock.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    load_dotenv(ROOT_DIR / ".env")
    bootstrap = args.bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092"
    return run_simulation(
        seed=args.seed,
        scenario=args.scenario,
        bootstrap_servers=bootstrap,
        delay=args.delay,
        cleanup=args.cleanup,
    )


if __name__ == "__main__":
    raise SystemExit(main())
