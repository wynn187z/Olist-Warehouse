"""Chụp và đối chiếu snapshot chỉ số DWH để kiểm chứng tính idempotent và backfill.

Chạy:
    python -m ingestion.verify_dwh_snapshot
    python -m ingestion.verify_dwh_snapshot --json
    python -m ingestion.verify_dwh_snapshot --save snapshot.json
    python -m ingestion.verify_dwh_snapshot --compare snapshot.json
"""

from __future__ import annotations

import argparse
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg

from ingestion.batch_load import get_dwh_conn_kwargs

SNAPSHOT_QUERIES: tuple[tuple[str, str], ...] = (
    ("raw_orders_count", "SELECT COUNT(*) FROM raw.raw_orders;"),
    ("fct_orders_count", "SELECT COUNT(*) FROM marts.fct_orders;"),
    (
        "fct_orders_dup_pk",
        "SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM marts.fct_orders;",
    ),
    (
        "fct_orders_jan_2018",
        (
            "SELECT COUNT(*) FROM marts.fct_orders "
            "WHERE purchase_date BETWEEN '2018-01-01' AND '2018-01-31';"
        ),
    ),
    ("fct_order_items_count", "SELECT COUNT(*) FROM marts.fct_order_items;"),
    ("v_bi_fct_orders_count", "SELECT COUNT(*) FROM marts.v_bi_fct_orders;"),
    (
        "v_bi_fct_order_items_count",
        "SELECT COUNT(*) FROM marts.v_bi_fct_order_items;",
    ),
    (
        "gmv",
        (
            "SELECT ROUND(COALESCE(SUM(price), 0), 2) FROM marts.v_bi_fct_order_items "
            "WHERE order_status NOT IN ('canceled', 'unavailable');"
        ),
    ),
    (
        "total_payment_value",
        (
            "SELECT ROUND(COALESCE(SUM(total_payment_value), 0), 2) "
            "FROM marts.v_bi_fct_orders;"
        ),
    ),
    (
        "unknown_sk_count",
        (
            "SELECT COUNT(*) FROM marts.fct_order_items "
            "WHERE seller_sk = '-1' OR product_sk = '-1';"
        ),
    ),
    (
        "is_late_count",
        "SELECT COUNT(*) FROM marts.v_bi_fct_orders WHERE is_late IS TRUE;",
    ),
    (
        "is_overdue_count",
        "SELECT COUNT(*) FROM marts.v_bi_fct_orders WHERE is_overdue IS TRUE;",
    ),
)

INVARIANT_ZERO_KEYS: tuple[str, ...] = ("fct_orders_dup_pk", "unknown_sk_count")


def _normalize_value(value: Any) -> int | str:
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, int):
        return value
    return str(value)


def collect_snapshot() -> dict[str, int | str]:
    """Đọc các chỉ số đối soát cốt lõi từ Postgres DWH (chỉ đọc)."""
    dwh_kwargs = get_dwh_conn_kwargs()
    snapshot: dict[str, int | str] = {}

    with psycopg.connect(**dwh_kwargs) as conn, conn.cursor() as cur:
        for key, sql in SNAPSHOT_QUERIES:
            cur.execute(sql)
            row = cur.fetchone()
            snapshot[key] = _normalize_value(row[0] if row else 0)

    return snapshot


def print_snapshot_table(snapshot: dict[str, int | str]) -> int:
    """In bảng chỉ số hiện tại và kiểm tra các bất biến bằng 0."""
    print(f"  {'Metric':<30} {'Value':>18}")
    print("  " + "-" * 50)
    for key, _ in SNAPSHOT_QUERIES:
        val = snapshot[key]
        display = f"{val:,}" if isinstance(val, int) else str(val)
        print(f"  {key:<30} {display:>18}")

    failures = [key for key in INVARIANT_ZERO_KEYS if snapshot.get(key) != 0]
    if failures:
        print(f"\nFAILED invariants (expected 0): {', '.join(failures)}")
        return 1

    print("\nOK: Invariants passed (fct_orders_dup_pk=0, unknown_sk_count=0).")
    return 0


def compare_snapshots(
    baseline: dict[str, int | str],
    current: dict[str, int | str],
) -> int:
    """So sánh snapshot hiện tại với baseline và kiểm tra bất biến bằng 0."""
    mismatches = 0
    print(f"  {'Metric':<30} {'Baseline':>16} {'Current':>16}  Status")
    print("  " + "-" * 74)
    for key, _ in SNAPSHOT_QUERIES:
        base_val = baseline.get(key)
        curr_val = current.get(key)
        matched = base_val == curr_val
        status = "MATCH" if matched else "DIFF"
        if not matched:
            mismatches += 1
        base_str = f"{base_val:,}" if isinstance(base_val, int) else str(base_val)
        curr_str = f"{curr_val:,}" if isinstance(curr_val, int) else str(curr_val)
        print(f"  {key:<30} {base_str:>16} {curr_str:>16}  [{status}]")

    invariant_failures = [key for key in INVARIANT_ZERO_KEYS if current.get(key) != 0]
    if mismatches or invariant_failures:
        if mismatches:
            print(f"\nFAILED: {mismatches} metric(s) differ from baseline.")
        if invariant_failures:
            print(f"FAILED invariants (expected 0): {', '.join(invariant_failures)}")
        return 1

    print("\nSUCCESS: All metrics match baseline and invariants passed.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Capture and compare Olist DWH snapshot metrics for idempotency checks."
    )
    parser.add_argument(
        "--save",
        type=Path,
        default=None,
        help="Write the collected snapshot JSON to this file path.",
    )
    parser.add_argument(
        "--compare",
        type=Path,
        default=None,
        help="Compare current metrics against a previously saved snapshot JSON file.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the snapshot as JSON to stdout.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    current = collect_snapshot()

    if args.save is not None:
        args.save.parent.mkdir(parents=True, exist_ok=True)
        args.save.write_text(json.dumps(current, indent=2) + "\n", encoding="utf-8")
        print(f"Saved DWH snapshot to {args.save}")

    if args.compare is not None:
        baseline = json.loads(args.compare.read_text(encoding="utf-8"))
        return compare_snapshots(baseline, current)

    if args.json:
        print(json.dumps(current, indent=2))
        return 0 if all(current.get(k) == 0 for k in INVARIANT_ZERO_KEYS) else 1

    return print_snapshot_table(current)


if __name__ == "__main__":
    raise SystemExit(main())
