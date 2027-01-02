"""Kiểm chứng tự động 6 kịch bản CDC, SCD2 point-in-time join và soft delete trên DWH.

Chỉ đọc (read-only) trên Postgres DWH (`raw`, `staging`, `marts`).

Chạy:
    python -m ingestion.verify_cdc_scenarios --seed 42
"""

from __future__ import annotations

import argparse
from datetime import date, datetime
from decimal import Decimal

import psycopg
from dotenv import load_dotenv

from ingestion.batch_load import ROOT_DIR, get_dwh_conn_kwargs

T3 = datetime(2018, 10, 20, 10, 0, 0)
T4 = datetime(2018, 10, 21, 10, 0, 0)
LATE_PURCHASE_DATE = date(2018, 10, 19)
FAR_FUTURE = datetime(9999, 12, 31, 0, 0, 0)


def _check_sim_clock(cur: psycopg.Cursor) -> tuple[bool, str]:
    cur.execute("SELECT sim_now FROM staging.stg_sim_clock;")
    rows = cur.fetchall()
    if len(rows) != 1:
        return False, f"expected 1 row in stg_sim_clock, got {len(rows)}"
    sim_now = rows[0][0]
    ok = sim_now == T4
    return ok, f"sim_now={sim_now} (expected {T4})"


def _check_insert(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    oid = f"{p}order_insert"
    cur.execute(
        "SELECT order_status, is_deleted FROM marts.fct_orders WHERE order_id = %s;",
        (oid,),
    )
    fct_rows = cur.fetchall()
    cur.execute(
        "SELECT order_status, total_payment_value, latest_review_score "
        "FROM marts.v_bi_fct_orders WHERE order_id = %s;",
        (oid,),
    )
    bi_rows = cur.fetchall()
    ok = (
        len(fct_rows) == 1
        and fct_rows[0] == ("created", False)
        and len(bi_rows) == 1
        and bi_rows[0][0] == "created"
        and Decimal(str(bi_rows[0][1])) == Decimal("115.00")
        and int(bi_rows[0][2]) == 5
    )
    return ok, f"fct={fct_rows}, bi={bi_rows}"


def _check_update(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    oid = f"{p}order_update"
    cur.execute("SELECT COUNT(*) FROM raw.raw_orders WHERE order_id = %s;", (oid,))
    raw_cnt = int(cur.fetchone()[0])
    cur.execute(
        "SELECT order_status, is_timeline_valid, is_late FROM marts.fct_orders WHERE order_id = %s;",
        (oid,),
    )
    fct_rows = cur.fetchall()
    cur.execute(
        "SELECT order_status, latest_review_score FROM marts.v_bi_fct_orders WHERE order_id = %s;",
        (oid,),
    )
    bi_rows = cur.fetchall()
    ok = (
        raw_cnt >= 4
        and len(fct_rows) == 1
        and fct_rows[0] == ("delivered", True, False)
        and len(bi_rows) == 1
        and bi_rows[0][0] == "delivered"
        and int(bi_rows[0][1]) == 5
    )
    return ok, f"raw_events={raw_cnt}, fct={fct_rows}, bi={bi_rows}"


def _check_late(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    oid = f"{p}order_late"
    cur.execute(
        "SELECT order_status, purchase_date FROM marts.fct_orders WHERE order_id = %s;",
        (oid,),
    )
    fct_rows = cur.fetchall()
    cur.execute(
        "SELECT order_status, purchase_date FROM marts.v_bi_fct_orders WHERE order_id = %s;",
        (oid,),
    )
    bi_rows = cur.fetchall()
    ok = (
        len(fct_rows) == 1
        and fct_rows[0] == ("approved", LATE_PURCHASE_DATE)
        and len(bi_rows) == 1
        and bi_rows[0] == ("approved", LATE_PURCHASE_DATE)
    )
    return ok, f"fct={fct_rows}, bi={bi_rows}"


def _check_duplicate(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    oid = f"{p}order_insert"
    cur.execute("SELECT COUNT(*) FROM raw.raw_orders WHERE order_id = %s;", (oid,))
    raw_cnt = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM staging.stg_orders WHERE order_id = %s;", (oid,))
    stg_cnt = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM marts.fct_orders WHERE order_id = %s;", (oid,))
    fct_cnt = int(cur.fetchone()[0])
    ok = raw_cnt >= 2 and stg_cnt == 1 and fct_cnt == 1
    return ok, f"raw={raw_cnt} (>=2), stg={stg_cnt} (1), fct={fct_cnt} (1)"


def _check_delete(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    del_oid = f"{p}order_delete"
    del_sid = f"{p}seller_del"
    before_oid = f"{p}order_before_seller_del"

    cur.execute("SELECT is_deleted FROM marts.fct_orders WHERE order_id = %s;", (del_oid,))
    fct_rows = cur.fetchall()
    cur.execute("SELECT COUNT(*) FROM marts.v_bi_fct_orders WHERE order_id = %s;", (del_oid,))
    bi_order_cnt = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) FROM marts.v_bi_fct_order_items WHERE order_id = %s;", (del_oid,))
    bi_item_cnt = int(cur.fetchone()[0])

    cur.execute(
        "SELECT seller_sk, seller_city, valid_to, is_current "
        "FROM marts.dim_seller WHERE seller_id = %s;",
        (del_sid,),
    )
    seller_rows = cur.fetchall()

    cur.execute(
        "SELECT oi.seller_sk, s.seller_city "
        "FROM marts.fct_order_items oi "
        "LEFT JOIN marts.dim_seller s ON oi.seller_sk = s.seller_sk "
        "WHERE oi.order_id = %s;",
        (before_oid,),
    )
    before_rows = cur.fetchall()

    ok = (
        len(fct_rows) == 1
        and fct_rows[0] == (True,)
        and bi_order_cnt == 0
        and bi_item_cnt == 0
        and len(seller_rows) == 1
        and seller_rows[0][2] == T4
        and seller_rows[0][3] is False
        and len(before_rows) == 1
        and before_rows[0][0] != "-1"
        and before_rows[0][1] == "rio de janeiro"
    )
    return ok, (
        f"del_fct={fct_rows}, bi_orders={bi_order_cnt}, bi_items={bi_item_cnt}, "
        f"seller_del={seller_rows}, before_order={before_rows}"
    )


def _check_scd2(cur: psycopg.Cursor, p: str) -> tuple[bool, str]:
    sid = f"{p}seller_scd2"
    pid = f"{p}prod_scd2"
    v1_oid = f"{p}order_scd2_v1"
    v2_oid = f"{p}order_scd2_v2"

    cur.execute(
        "SELECT seller_sk, seller_city, valid_from, valid_to, is_current "
        "FROM marts.dim_seller WHERE seller_id = %s ORDER BY valid_from;",
        (sid,),
    )
    s_vers = cur.fetchall()

    cur.execute(
        "SELECT product_sk, product_category_name, product_category_name_english, valid_from, valid_to, is_current "
        "FROM marts.dim_product WHERE product_id = %s ORDER BY valid_from;",
        (pid,),
    )
    p_vers = cur.fetchall()

    cur.execute(
        "SELECT oi.order_id, oi.seller_sk, s.seller_city, oi.product_sk, p.product_category_name_english "
        "FROM marts.fct_order_items oi "
        "JOIN marts.dim_seller s ON oi.seller_sk = s.seller_sk "
        "JOIN marts.dim_product p ON oi.product_sk = p.product_sk "
        "WHERE oi.order_id IN (%s, %s) ORDER BY oi.order_id;",
        (v1_oid, v2_oid),
    )
    joins = {row[0]: row[1:] for row in cur.fetchall()}

    v1 = joins.get(v1_oid)
    v2 = joins.get(v2_oid)

    seller_ok = (
        len(s_vers) == 2
        and s_vers[0][1] == "sao paulo"
        and s_vers[0][3] == T3
        and s_vers[0][4] is False
        and s_vers[1][1] == "campinas"
        and s_vers[1][2] == T3
        and s_vers[1][3] == FAR_FUTURE
        and s_vers[1][4] is True
    )
    prod_ok = (
        len(p_vers) == 2
        and p_vers[0][1] == "beleza_saude"
        and p_vers[0][2] == "health_beauty"
        and p_vers[0][4] == T3
        and p_vers[0][5] is False
        and p_vers[1][1] == "esporte_lazer"
        and p_vers[1][2] == "sports_leisure"
        and p_vers[1][3] == T3
        and p_vers[1][4] == FAR_FUTURE
        and p_vers[1][5] is True
    )
    join_ok = (
        v1 is not None
        and v2 is not None
        and v1[1] == "sao paulo"
        and v1[3] == "health_beauty"
        and v2[1] == "campinas"
        and v2[3] == "sports_leisure"
        and v1[0] != v2[0]
        and v1[2] != v2[2]
    )
    ok = seller_ok and prod_ok and join_ok
    return ok, (
        f"seller_vers={len(s_vers)} (ok={seller_ok}), prod_vers={len(p_vers)} (ok={prod_ok}), "
        f"v1={v1}, v2={v2}"
    )


def _check_invariants(cur: psycopg.Cursor) -> tuple[bool, str]:
    cur.execute(
        "SELECT COUNT(*) FROM marts.fct_order_items "
        "WHERE seller_sk = '-1' OR product_sk = '-1';"
    )
    unknown_sk = int(cur.fetchone()[0])
    cur.execute("SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM marts.fct_orders;")
    dup_pk = int(cur.fetchone()[0])
    ok = unknown_sk == 0 and dup_pk == 0
    return ok, f"unknown_sk_count={unknown_sk}, fct_orders_dup_pk={dup_pk}"


def run_checks(seed: int) -> int:
    p = f"sim_s{seed}_"
    dwh_kwargs = get_dwh_conn_kwargs()
    checks = [
        ("sim_clock", lambda cur: _check_sim_clock(cur)),
        ("insert", lambda cur: _check_insert(cur, p)),
        ("update", lambda cur: _check_update(cur, p)),
        ("late", lambda cur: _check_late(cur, p)),
        ("duplicate", lambda cur: _check_duplicate(cur, p)),
        ("delete", lambda cur: _check_delete(cur, p)),
        ("scd2", lambda cur: _check_scd2(cur, p)),
        ("invariants", lambda cur: _check_invariants(cur)),
    ]

    passed = 0
    print(f"Verifying CDC scenarios for seed={seed} (prefix='{p}') on {dwh_kwargs['host']}:{dwh_kwargs['port']}/{dwh_kwargs['dbname']}")
    print(f"  {'Scenario':<14} {'Status':<6}  Detail")
    print("  " + "-" * 78)

    with psycopg.connect(**dwh_kwargs) as conn, conn.cursor() as cur:
        for name, fn in checks:
            ok, detail = fn(cur)
            if ok:
                passed += 1
            status = "PASS" if ok else "FAIL"
            print(f"  {name:<14} {status:<6}  {detail}")

    total = len(checks)
    if passed == total:
        print(f"\nSUCCESS: {passed}/{total} CDC verification checks passed.")
        return 0
    print(f"\nFAILED: {passed}/{total} CDC verification checks passed.")
    return 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify all 6 CDC scenarios, SCD2 point-in-time joins, and soft deletes in DWH."
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Simulator seed to verify (default: 42).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    load_dotenv(ROOT_DIR / ".env")
    return run_checks(args.seed)


if __name__ == "__main__":
    raise SystemExit(main())
