"""Profile dữ liệu Olist CSV và xuất báo cáo Markdown.

Chạy:
    python -m ingestion.profile_data
    python -m ingestion.profile_data --data-dir data/raw --output docs/data_profile_report.md
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = ROOT_DIR / "data" / "raw"
DEFAULT_REPORT_PATH = ROOT_DIR / "docs" / "data_profile_report.md"

EXPECTED_FILES: dict[str, list[str]] = {
    "olist_orders_dataset.csv": ["order_id"],
    "olist_order_items_dataset.csv": ["order_id", "order_item_id"],
    "olist_order_payments_dataset.csv": ["order_id", "payment_sequential"],
    "olist_order_reviews_dataset.csv": ["review_id", "order_id"],
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_geolocation_dataset.csv": [],
    "product_category_name_translation.csv": ["product_category_name"],
}

ZIP_COLS: dict[str, list[str]] = {
    "olist_customers_dataset.csv": ["customer_zip_code_prefix"],
    "olist_sellers_dataset.csv": ["seller_zip_code_prefix"],
    "olist_geolocation_dataset.csv": ["geolocation_zip_code_prefix"],
}

TIMESTAMP_COLS: dict[str, list[str]] = {
    "olist_orders_dataset.csv": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ],
    "olist_order_items_dataset.csv": ["shipping_limit_date"],
    "olist_order_reviews_dataset.csv": ["review_creation_date", "review_answer_timestamp"],
}

ORDER_TIMELINE_COLS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

# Khung tọa độ địa lý hợp lệ của Brazil (xấp xỉ, bao gồm hải đảo gần bờ)
BRAZIL_LAT_RANGE = (-35.0, 6.0)
BRAZIL_LNG_RANGE = (-75.0, -30.0)


def check_files_exist(data_dir: Path = RAW_DATA_DIR) -> tuple[list[str], list[str]]:
    """Trả về danh sách (file đã có, file còn thiếu) trong data/raw."""
    present = [name for name in EXPECTED_FILES if (data_dir / name).exists()]
    missing = [name for name in EXPECTED_FILES if not (data_dir / name).exists()]
    return present, missing


def _fmt_int(value: float) -> str:
    return f"{int(value):,}"


def _fmt_pct(part: int, total: int) -> str:
    if total == 0:
        return "0.00%"
    return f"{(part / total) * 100:.2f}%"


def _fmt_float(value: float | None, decimals: int = 2) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{value:,.{decimals}f}"


def _md_table(headers: list[str], rows: list[list[Any]]) -> str:
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for row in rows:
        lines.append("| " + " | ".join(str(cell) for cell in row) + " |")
    return "\n".join(lines)


def load_datasets(data_dir: Path) -> tuple[dict[str, pd.DataFrame], list[dict[str, Any]]]:
    """Đọc toàn bộ 9 file CSV với kiểu dữ liệu tường minh cho zip code và timestamp."""
    datasets: dict[str, pd.DataFrame] = {}
    parse_issues: list[dict[str, Any]] = []

    for filename in EXPECTED_FILES:
        path = data_dir / filename
        dtype_map = {col: "str" for col in ZIP_COLS.get(filename, [])}
        df = pd.read_csv(path, dtype=dtype_map, encoding="utf-8-sig", low_memory=False)

        for col in TIMESTAMP_COLS.get(filename, []):
            if col not in df.columns:
                continue
            raw_non_null = df[col].notna().sum()
            parsed = pd.to_datetime(df[col], errors="coerce")
            failed = int(raw_non_null - parsed.notna().sum())
            if failed > 0:
                parse_issues.append({"file": filename, "column": col, "failed_count": failed})
            df[col] = parsed

        datasets[filename] = df

    return datasets, parse_issues


def profile_row_counts_and_schema(
    data_dir: Path, datasets: dict[str, pd.DataFrame], parse_issues: list[dict[str, Any]]
) -> tuple[str, list[str]]:
    """Thống kê số dòng, số cột, dung lượng, schema và phát hiện tên cột bất thường."""
    summary_rows: list[list[Any]] = []
    schema_notes: list[str] = []
    findings: list[str] = []

    for filename, df in datasets.items():
        size_mb = (data_dir / filename).stat().st_size / (1024 * 1024)
        summary_rows.append([
            f"`{filename}`",
            _fmt_int(len(df)),
            len(df.columns),
            f"{size_mb:.2f} MB",
        ])

        cols_desc = ", ".join(f"`{col}` ({dtype})" for col, dtype in df.dtypes.items())
        schema_notes.append(f"- **`{filename}`:** {cols_desc}")

    products_cols = set(datasets["olist_products_dataset.csv"].columns)
    typo_cols = sorted(col for col in ("product_name_lenght", "product_description_lenght") if col in products_cols)
    if typo_cols:
        cols_str = ", ".join(f"`{c}`" for c in typo_cols)
        findings.append(
            f"`olist_products_dataset.csv` có tên cột sai chính tả từ nguồn Kaggle: {cols_str} "
            "(cần đối chiếu khi tạo DDL `sql/oltp/01_init_oltp.sql`, `sql/dwh/01_init_dwh.sql` và chuẩn hóa lại ở tầng `staging`)."
        )

    parts = [
        _md_table(["File", "Số dòng", "Số cột", "Dung lượng"], summary_rows),
        "",
        "### Chi tiết cột & kiểu dữ liệu thực tế",
        *schema_notes,
    ]

    if parse_issues:
        issue_rows = [[f"`{i['file']}`", f"`{i['column']}`", _fmt_int(i["failed_count"])] for i in parse_issues]
        parts.extend(["", "### Lỗi parse timestamp", _md_table(["File", "Cột", "Số giá trị lỗi"], issue_rows)])
    else:
        parts.extend(["", "- **Parse timestamp:** không có lỗi chuyển đổi trên tất cả cột thời gian."])

    return "\n".join(parts), findings


def profile_null_rates(datasets: dict[str, pd.DataFrame]) -> tuple[str, list[str]]:
    """Thống kê tỷ lệ NULL từng cột và bảng chéo mốc giao hàng theo order_status."""
    null_rows: list[list[Any]] = []
    findings: list[str] = []

    for filename, df in datasets.items():
        total = len(df)
        for col in df.columns:
            null_cnt = int(df[col].isna().sum())
            if null_cnt > 0:
                null_rows.append([f"`{filename}`", f"`{col}`", _fmt_int(null_cnt), _fmt_pct(null_cnt, total)])

    orders = datasets["olist_orders_dataset.csv"]
    status_rows: list[list[Any]] = []
    for status, grp in orders.groupby("order_status", dropna=False):
        n = len(grp)
        row: list[Any] = [f"`{status}`", _fmt_int(n)]
        for col in ORDER_TIMELINE_COLS:
            row.append(_fmt_pct(int(grp[col].isna().sum()), n))
        status_rows.append(row)

    delivered_missing_date = int(
        ((orders["order_status"] == "delivered") & orders["order_delivered_customer_date"].isna()).sum()
    )
    non_delivered_with_date = int(
        ((orders["order_status"] != "delivered") & orders["order_delivered_customer_date"].notna()).sum()
    )
    if delivered_missing_date > 0:
        findings.append(f"Có **{_fmt_int(delivered_missing_date)}** đơn `order_status = 'delivered'` nhưng thiếu `order_delivered_customer_date`.")
    if non_delivered_with_date > 0:
        findings.append(f"Có **{_fmt_int(non_delivered_with_date)}** đơn chưa phải `delivered` nhưng đã có `order_delivered_customer_date`.")

    parts = [
        "### Cột có giá trị NULL (> 0)",
        _md_table(["File", "Cột", "Số NULL", "Tỷ lệ"], null_rows) if null_rows else "- Không có cột nào chứa NULL.",
        "",
        "### Tỷ lệ NULL các mốc thời gian theo `order_status`",
        _md_table(
            ["order_status", "Số đơn", "purchase", "approved", "carrier", "customer", "estimated"],
            status_rows,
        ),
        "",
        f"- Đơn `delivered` thiếu `order_delivered_customer_date`: **{_fmt_int(delivered_missing_date)}**",
        f"- Đơn khác `delivered` nhưng có `order_delivered_customer_date`: **{_fmt_int(non_delivered_with_date)}**",
    ]
    return "\n".join(parts), findings


def profile_keys_and_cardinality(datasets: dict[str, pd.DataFrame]) -> tuple[str, list[str]]:
    """Kiểm tra trùng khóa dự kiến và quan hệ đặc thù (reviews, customers, geolocation)."""
    pk_rows: list[list[Any]] = []
    findings: list[str] = []

    for filename, keys in EXPECTED_FILES.items():
        df = datasets[filename]
        if not keys:
            pk_rows.append([f"`{filename}`", "(không có PK duy nhất)", _fmt_int(len(df)), "-"])
            continue
        dup_rows = int(df.duplicated(subset=keys, keep=False).sum())
        extra_rows = int(df.duplicated(subset=keys, keep="first").sum())
        pk_rows.append([
            f"`{filename}`",
            ", ".join(f"`{k}`" for k in keys),
            _fmt_int(len(df)),
            f"{_fmt_int(extra_rows)} dòng thừa ({_fmt_int(dup_rows)} dòng liên quan)",
        ])
        if extra_rows > 0:
            findings.append(f"`{filename}` bị trùng khóa dự kiến ({', '.join(keys)}): {_fmt_int(extra_rows)} dòng thừa.")

    reviews = datasets["olist_order_reviews_dataset.csv"]
    review_order_counts = reviews.groupby("review_id")["order_id"].nunique()
    order_review_counts = reviews.groupby("order_id")["review_id"].nunique()
    shared_reviews = int((review_order_counts > 1).sum())
    multi_review_orders = int((order_review_counts > 1).sum())

    customers = datasets["olist_customers_dataset.csv"]
    n_cust_id = int(customers["customer_id"].nunique())
    n_cust_unique = int(customers["customer_unique_id"].nunique())
    repeat_buyers = int((customers.groupby("customer_unique_id")["customer_id"].nunique() > 1).sum())

    geo = datasets["olist_geolocation_dataset.csv"]
    n_geo_zip = int(geo["geolocation_zip_code_prefix"].nunique())
    max_rows_per_zip = int(geo.groupby("geolocation_zip_code_prefix").size().max())
    city_variants_per_zip = geo.groupby("geolocation_zip_code_prefix")["geolocation_city"].nunique()
    zips_multi_city = int((city_variants_per_zip > 1).sum())

    findings.append(
        f"`order_reviews`: **{_fmt_int(shared_reviews)}** `review_id` dùng chung cho nhiều `order_id` và "
        f"**{_fmt_int(multi_review_orders)}** `order_id` có nhiều `review_id`."
    )
    findings.append(
        f"`geolocation`: **{_fmt_int(zips_multi_city)}/{_fmt_int(n_geo_zip)}** mã vùng ({_fmt_pct(zips_multi_city, n_geo_zip)}) "
        "có nhiều cách viết tên thành phố (`geolocation_city`)."
    )

    parts = [
        _md_table(["File", "Khóa dự kiến", "Số dòng", "Trùng khóa"], pk_rows),
        "",
        "### Quan hệ đặc thù",
        (
            f"- **`order_reviews`:** {_fmt_int(shared_reviews)} `review_id` gắn với > 1 `order_id` (max {int(review_order_counts.max())}); "
            f"{_fmt_int(multi_review_orders)} `order_id` có > 1 `review_id` (max {int(order_review_counts.max())})."
        ),
        (
            f"- **`customers`:** {_fmt_int(n_cust_id)} `customer_id` ánh xạ về {_fmt_int(n_cust_unique)} `customer_unique_id`; "
            f"{_fmt_int(repeat_buyers)} khách ({_fmt_pct(repeat_buyers, n_cust_unique)}) có > 1 đơn hàng."
        ),
        (
            f"- **`geolocation`:** {_fmt_int(len(geo))} dòng trên {_fmt_int(n_geo_zip)} `zip_code_prefix` "
            f"(tối đa {_fmt_int(max_rows_per_zip)} dòng/mã vùng); "
            f"{_fmt_int(zips_multi_city)} mã vùng ({_fmt_pct(zips_multi_city, n_geo_zip)}) có > 1 biến thể tên thành phố."
        ),
    ]
    return "\n".join(parts), findings


def profile_foreign_keys_and_coverage(datasets: dict[str, pd.DataFrame]) -> tuple[str, list[str]]:
    """Kiểm tra khóa ngoại mồ côi và độ phủ chiều ngược."""
    orders = datasets["olist_orders_dataset.csv"]
    items = datasets["olist_order_items_dataset.csv"]
    payments = datasets["olist_order_payments_dataset.csv"]
    reviews = datasets["olist_order_reviews_dataset.csv"]
    customers = datasets["olist_customers_dataset.csv"]
    sellers = datasets["olist_sellers_dataset.csv"]
    products = datasets["olist_products_dataset.csv"]
    trans = datasets["product_category_name_translation.csv"]
    geo = datasets["olist_geolocation_dataset.csv"]

    fk_checks = [
        ("orders.customer_id → customers.customer_id", orders["customer_id"], set(customers["customer_id"])),
        ("order_items.order_id → orders.order_id", items["order_id"], set(orders["order_id"])),
        ("order_items.product_id → products.product_id", items["product_id"], set(products["product_id"])),
        ("order_items.seller_id → sellers.seller_id", items["seller_id"], set(sellers["seller_id"])),
        ("order_payments.order_id → orders.order_id", payments["order_id"], set(orders["order_id"])),
        ("order_reviews.order_id → orders.order_id", reviews["order_id"], set(orders["order_id"])),
        (
            "products.product_category_name (non-null) → translation",
            products["product_category_name"].dropna(),
            set(trans["product_category_name"].dropna()),
        ),
    ]

    fk_rows: list[list[Any]] = []
    findings: list[str] = []
    for label, child_series, parent_set in fk_checks:
        total = len(child_series)
        orphans = int((~child_series.isin(parent_set)).sum())
        fk_rows.append([label, _fmt_int(total), _fmt_int(orphans), _fmt_pct(orphans, total)])
        if orphans > 0:
            unique_orphans = int(child_series[~child_series.isin(parent_set)].nunique())
            findings.append(f"Khóa ngoại `{label}` có **{_fmt_int(orphans)}** dòng ({_fmt_int(unique_orphans)} giá trị duy nhất) không khớp bảng cha.")

    # Độ phủ chiều ngược
    order_ids_with_items = set(items["order_id"])
    orders_no_items = orders[~orders["order_id"].isin(order_ids_with_items)]
    no_items_by_status = orders_no_items["order_status"].value_counts().to_dict()
    no_items_desc = ", ".join(f"`{k}`: {_fmt_int(v)}" for k, v in no_items_by_status.items()) or "không có"

    order_ids_with_payments = set(payments["order_id"])
    orders_no_payments = int((~orders["order_id"].isin(order_ids_with_payments)).sum())

    geo_zips = set(geo["geolocation_zip_code_prefix"].dropna())
    cust_zip_missing = int((~customers["customer_zip_code_prefix"].isin(geo_zips)).sum())
    seller_zip_missing = int((~sellers["seller_zip_code_prefix"].isin(geo_zips)).sum())

    if len(orders_no_items) > 0:
        findings.append(
            f"Có **{_fmt_int(len(orders_no_items))}** đơn trong `orders` không có bản ghi nào ở `order_items` ({no_items_desc})."
        )
    if orders_no_payments > 0:
        findings.append(f"Có **{_fmt_int(orders_no_payments)}** đơn trong `orders` không có bản ghi thanh toán.")

    parts = [
        "### Khóa ngoại mồ côi",
        _md_table(["Quan hệ", "Số dòng kiểm tra", "Số mồ côi", "Tỷ lệ"], fk_rows),
        "",
        "### Độ phủ chiều ngược",
        f"- Đơn trong `orders` không có dòng ở `order_items`: **{_fmt_int(len(orders_no_items))}** ({no_items_desc}).",
        f"- Đơn trong `orders` không có dòng ở `order_payments`: **{_fmt_int(orders_no_payments)}**.",
        f"- `customers` có mã vùng không xuất hiện trong `geolocation`: **{_fmt_int(cust_zip_missing)}** ({_fmt_pct(cust_zip_missing, len(customers))}).",
        f"- `sellers` có mã vùng không xuất hiện trong `geolocation`: **{_fmt_int(seller_zip_missing)}** ({_fmt_pct(seller_zip_missing, len(sellers))}).",
    ]
    return "\n".join(parts), findings


def profile_timelines(orders: pd.DataFrame) -> tuple[str, list[str]]:
    """Phát hiện mốc thời gian đảo ngược trên bảng orders."""
    pairs = [
        ("approved < purchase", "order_approved_at", "order_purchase_timestamp"),
        ("carrier < approved", "order_delivered_carrier_date", "order_approved_at"),
        ("customer < carrier", "order_delivered_customer_date", "order_delivered_carrier_date"),
        ("customer < purchase", "order_delivered_customer_date", "order_purchase_timestamp"),
    ]

    rows: list[list[Any]] = []
    invalid_any = pd.Series(False, index=orders.index)

    for label, later_col, earlier_col in pairs:
        comparable = orders[later_col].notna() & orders[earlier_col].notna()
        reversed_mask = comparable & (orders[later_col] < orders[earlier_col])
        if label != "customer < purchase":
            invalid_any |= reversed_mask
        comp_cnt = int(comparable.sum())
        rev_cnt = int(reversed_mask.sum())
        rows.append([f"`{label}`", _fmt_int(comp_cnt), _fmt_int(rev_cnt), _fmt_pct(rev_cnt, comp_cnt)])

    total_invalid = int(invalid_any.sum())
    findings = [
        (
            f"Tổng số đơn có `is_timeline_valid = FALSE` (đảo ngược ở 1 trong 3 khâu): "
            f"**{_fmt_int(total_invalid)}/{_fmt_int(len(orders))}** ({_fmt_pct(total_invalid, len(orders))})."
        )
    ]

    parts = [
        _md_table(["Cặp mốc kiểm tra", "Số đơn đủ cả 2 mốc", "Số đơn đảo ngược", "Tỷ lệ"], rows),
        "",
        (
            f"- Tổng số đơn `is_timeline_valid = FALSE` (vi phạm 1 trong 3 khâu `approve`, `handling`, `shipping`): "
            f"**{_fmt_int(total_invalid)}** ({_fmt_pct(total_invalid, len(orders))})."
        ),
    ]
    return "\n".join(parts), findings


def profile_payment_reconciliation(
    items: pd.DataFrame, payments: pd.DataFrame
) -> tuple[str, list[str]]:
    """Đối soát SUM(price + freight_value) với SUM(payment_value) theo từng đơn."""
    items_agg = items.groupby("order_id", as_index=False).agg(
        price_sum=("price", "sum"),
        freight_sum=("freight_value", "sum"),
    )
    items_agg["expected_total"] = items_agg["price_sum"] + items_agg["freight_sum"]

    pay_agg = payments.groupby("order_id", as_index=False).agg(
        payment_sum=("payment_value", "sum"),
    )

    merged = items_agg.merge(pay_agg, on="order_id", how="outer", indicator=True)
    both = merged[merged["_merge"] == "both"].copy()
    both["diff"] = both["payment_sum"] - both["expected_total"]
    both["abs_diff"] = both["diff"].abs()

    only_items = int((merged["_merge"] == "left_only").sum())
    only_payments = int((merged["_merge"] == "right_only").sum())
    total_orders = len(merged)

    buckets = [
        ("Khớp (`|diff| <= 0.01`)", int((both["abs_diff"] <= 0.01).sum())),
        ("Lệch nhỏ (`0.01 < |diff| <= 1.00`)", int(((both["abs_diff"] > 0.01) & (both["abs_diff"] <= 1.0)).sum())),
        ("Lệch vừa (`1.00 < |diff| <= 10.00`)", int(((both["abs_diff"] > 1.0) & (both["abs_diff"] <= 10.0)).sum())),
        ("Lệch lớn (`|diff| > 10.00`)", int((both["abs_diff"] > 10.0).sum())),
        ("Chỉ có trong `order_items`", only_items),
        ("Chỉ có trong `order_payments`", only_payments),
    ]
    bucket_rows = [[name, _fmt_int(cnt), _fmt_pct(cnt, total_orders)] for name, cnt in buckets]

    total_price = float(items["price"].sum())
    total_freight = float(items["freight_value"].sum())
    total_expected = total_price + total_freight
    total_payment = float(payments["payment_value"].sum())
    total_diff = total_payment - total_expected

    top_diffs = both.sort_values("abs_diff", ascending=False).head(5)
    top_rows = [
        [
            f"`{r.order_id}`",
            _fmt_float(r.expected_total),
            _fmt_float(r.payment_sum),
            _fmt_float(r.diff),
        ]
        for r in top_diffs.itertuples()
    ]

    findings = [
        (
            f"Đối soát thanh toán: tổng `payment_value` lệch **{_fmt_float(total_diff)}** so với tổng `price + freight_value` "
            f"(lệch > 0.01: **{_fmt_int(int((both['abs_diff'] > 0.01).sum()))}** đơn; chỉ có payments: **{_fmt_int(only_payments)}**; chỉ có items: **{_fmt_int(only_items)}**)."
        )
    ]

    parts = [
        _md_table(
            ["Chỉ số tổng", "Giá trị"],
            [
                ["Tổng `price`", _fmt_float(total_price)],
                ["Tổng `freight_value`", _fmt_float(total_freight)],
                ["Tổng `price + freight_value`", _fmt_float(total_expected)],
                ["Tổng `payment_value`", _fmt_float(total_payment)],
                ["Chênh lệch (`payment - expected`)", _fmt_float(total_diff)],
            ],
        ),
        "",
        "### Phân nhóm sai lệch theo đơn",
        _md_table(["Nhóm", "Số đơn", "Tỷ lệ"], bucket_rows),
        "",
        "### Top 5 đơn chênh lệch lớn nhất",
        _md_table(["order_id", "price + freight", "payment_value", "diff"], top_rows),
    ]
    return "\n".join(parts), findings


def _numeric_stats_row(label: str, series: pd.Series) -> list[Any]:
    clean = pd.to_numeric(series, errors="coerce").dropna()
    if clean.empty:
        return [label, "0", "-", "-", "-", "-", "-", "-", "-"]
    non_pos = int((clean <= 0).sum())
    return [
        label,
        _fmt_int(len(clean)),
        _fmt_float(clean.min()),
        _fmt_float(clean.quantile(0.01)),
        _fmt_float(clean.quantile(0.50)),
        _fmt_float(clean.quantile(0.90)),
        _fmt_float(clean.quantile(0.99)),
        _fmt_float(clean.max()),
        _fmt_int(non_pos),
    ]


def profile_outliers(datasets: dict[str, pd.DataFrame]) -> tuple[str, list[str]]:
    """Phân phối & outlier về giá, phí ship, thanh toán, số ngày giao và tọa độ geo."""
    orders = datasets["olist_orders_dataset.csv"]
    items = datasets["olist_order_items_dataset.csv"]
    payments = datasets["olist_order_payments_dataset.csv"]
    geo = datasets["olist_geolocation_dataset.csv"]

    approve_days = (orders["order_approved_at"] - orders["order_purchase_timestamp"]).dt.total_seconds() / 86400.0
    handling_days = (orders["order_delivered_carrier_date"] - orders["order_approved_at"]).dt.total_seconds() / 86400.0
    shipping_days = (
        orders["order_delivered_customer_date"] - orders["order_delivered_carrier_date"]
    ).dt.total_seconds() / 86400.0
    total_days = (
        orders["order_delivered_customer_date"] - orders["order_purchase_timestamp"]
    ).dt.total_seconds() / 86400.0

    stat_rows = [
        _numeric_stats_row("`price`", items["price"]),
        _numeric_stats_row("`freight_value`", items["freight_value"]),
        _numeric_stats_row("`payment_value`", payments["payment_value"]),
        _numeric_stats_row("`payment_installments`", payments["payment_installments"]),
        _numeric_stats_row("`approve_days` (>=0)", approve_days[approve_days >= 0]),
        _numeric_stats_row("`handling_days` (>=0)", handling_days[handling_days >= 0]),
        _numeric_stats_row("`shipping_days` (>=0)", shipping_days[shipping_days >= 0]),
        _numeric_stats_row("`total_delivery_days` (>=0)", total_days[total_days >= 0]),
    ]

    out_of_brazil = (
        (geo["geolocation_lat"] < BRAZIL_LAT_RANGE[0])
        | (geo["geolocation_lat"] > BRAZIL_LAT_RANGE[1])
        | (geo["geolocation_lng"] < BRAZIL_LNG_RANGE[0])
        | (geo["geolocation_lng"] > BRAZIL_LNG_RANGE[1])
    )
    geo_outliers = int(out_of_brazil.sum())

    findings = []
    if geo_outliers > 0:
        findings.append(
            f"`geolocation` có **{_fmt_int(geo_outliers)}** tọa độ nằm ngoài khung địa lý Brazil "
            f"(củng cố quyết định dùng trung vị `lat`/`lng` cho `dim_geo`)."
        )

    parts = [
        _md_table(["Chỉ số", "Số dòng", "Min", "P01", "P50", "P90", "P99", "Max", "<= 0"], stat_rows),
        "",
        (
            f"- Tọa độ `geolocation` ngoài khung Brazil (`lat` ∈ [{BRAZIL_LAT_RANGE[0]}, {BRAZIL_LAT_RANGE[1]}], "
            f"`lng` ∈ [{BRAZIL_LNG_RANGE[0]}, {BRAZIL_LNG_RANGE[1]}]): **{_fmt_int(geo_outliers)}** "
            f"({_fmt_pct(geo_outliers, len(geo))})."
        ),
    ]
    return "\n".join(parts), findings


def profile_monthly_bounds(
    orders: pd.DataFrame, items: pd.DataFrame
) -> tuple[str, list[str]]:
    """Phân bố số đơn, tỷ lệ giao trễ và GMV theo tháng để phát hiện tháng biên thiếu dữ liệu."""
    o = orders.copy()
    o["month"] = o["order_purchase_timestamp"].dt.to_period("M").astype(str)
    o["is_delivered"] = o["order_delivered_customer_date"].notna()
    o["is_late"] = o["is_delivered"] & (
        o["order_delivered_customer_date"].dt.date > o["order_estimated_delivery_date"].dt.date
    )

    valid_orders = o.loc[~o["order_status"].isin(["canceled", "unavailable"]), ["order_id", "month"]]
    gmv_by_month = (
        items[["order_id", "price"]]
        .merge(valid_orders, on="order_id", how="inner")
        .groupby("month")["price"]
        .sum()
    )

    monthly = o.groupby("month", as_index=False).agg(
        total_orders=("order_id", "count"),
        delivered_orders=("is_delivered", "sum"),
        late_orders=("is_late", "sum"),
    )
    monthly["gmv"] = monthly["month"].map(gmv_by_month).fillna(0.0)

    rows = [
        [
            r.month,
            _fmt_int(r.total_orders),
            _fmt_int(r.delivered_orders),
            _fmt_int(r.late_orders),
            _fmt_pct(int(r.late_orders), int(r.delivered_orders)),
            _fmt_float(r.gmv),
        ]
        for r in monthly.itertuples()
    ]

    min_ts = o["order_purchase_timestamp"].min()
    max_ts = o["order_purchase_timestamp"].max()
    low_volume_months = monthly[monthly["total_orders"] < 100]["month"].tolist()
    findings = []
    if low_volume_months:
        months_str = ", ".join(f"`{m}`" for m in low_volume_months)
        findings.append(
            f"Các tháng biên có < 100 đơn hàng: {months_str} (cần lưu ý lọc khi vẽ biểu đồ xu hướng theo tháng để tránh rơi giả tạo)."
        )

    parts = [
        f"- Khoảng thời gian `order_purchase_timestamp`: **`{min_ts}`** → **`{max_ts}`**.",
        "",
        _md_table(
            ["Tháng", "Tổng đơn", "Đã giao", "Giao trễ", "Tỷ lệ trễ", "GMV (loại canceled/unavailable)"],
            rows,
        ),
    ]
    return "\n".join(parts), findings


def render_markdown_report(sections: list[tuple[str, str]], findings: list[str], data_dir: Path) -> str:
    """Tổng hợp toàn bộ kết quả profile thành báo cáo Markdown."""
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        "# Báo cáo Profile Dữ liệu Olist",
        "",
        f"- **Nguồn dữ liệu:** `{data_dir}`",
        f"- **Thời điểm chạy:** `{now_str}`",
        f"- **Số file CSV:** `{len(EXPECTED_FILES)}/{len(EXPECTED_FILES)}`",
        "",
        "## Tóm tắt phát hiện chính",
        "",
    ]
    for item in findings:
        lines.append(f"- {item}")

    for title, body in sections:
        lines.extend(["", f"## {title}", "", body])

    lines.append("")
    return "\n".join(lines)


def run_profile(data_dir: Path = RAW_DATA_DIR, output_path: Path | None = DEFAULT_REPORT_PATH) -> int:
    """Chạy toàn bộ pipeline profile và tùy chọn xuất báo cáo Markdown."""
    present, missing = check_files_exist(data_dir)
    print(f"Found {len(present)}/{len(EXPECTED_FILES)} CSV files in {data_dir}")
    if missing:
        print("Missing files:")
        for name in missing:
            print(f"  - {name}")
        return 1

    print("Loading CSV datasets...")
    datasets, parse_issues = load_datasets(data_dir)

    findings: list[str] = []
    sections: list[tuple[str, str]] = []

    checks = [
        ("1. Số dòng, dung lượng & schema", profile_row_counts_and_schema(data_dir, datasets, parse_issues)),
        ("2. Tỷ lệ NULL & mốc giao hàng theo trạng thái", profile_null_rates(datasets)),
        ("3. Khóa chính & quan hệ đặc thù", profile_keys_and_cardinality(datasets)),
        ("4. Khóa ngoại mồ côi & độ phủ dữ liệu", profile_foreign_keys_and_coverage(datasets)),
        ("5. Mốc thời gian đảo ngược (timeline)", profile_timelines(datasets["olist_orders_dataset.csv"])),
        (
            "6. Đối soát thanh toán vs đơn hàng",
            profile_payment_reconciliation(
                datasets["olist_order_items_dataset.csv"],
                datasets["olist_order_payments_dataset.csv"],
            ),
        ),
        ("7. Phân phối, outlier & tọa độ địa lý", profile_outliers(datasets)),
        (
            "8. Phân bố theo tháng & biên dữ liệu",
            profile_monthly_bounds(
                datasets["olist_orders_dataset.csv"],
                datasets["olist_order_items_dataset.csv"],
            ),
        ),
    ]

    for title, (body, check_findings) in checks:
        sections.append((title, body))
        findings.extend(check_findings)

    report = render_markdown_report(sections, findings, data_dir)
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(report, encoding="utf-8")
        print(f"Report written to: {output_path}")

    print("\nKey findings:")
    for item in findings:
        print(f"  - {item}")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Profile Olist CSV datasets and emit a Markdown report.")
    parser.add_argument("--data-dir", type=Path, default=RAW_DATA_DIR, help="Directory containing Olist CSV files")
    parser.add_argument("--output", type=Path, default=DEFAULT_REPORT_PATH, help="Output Markdown report path")
    parser.add_argument("--no-report", action="store_true", help="Print findings to console without writing file")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_path = None if args.no_report else args.output
    return run_profile(data_dir=args.data_dir, output_path=output_path)


if __name__ == "__main__":
    raise SystemExit(main())
