# Olist E-Commerce & Logistics Data Warehouse

Nền tảng Data Engineering end-to-end xây dựng trên bộ dữ liệu thương mại điện tử **Olist** (Kaggle): mô phỏng luồng dữ liệu OLTP, thu thập batch & CDC (Debezium + Kafka KRaft), kho dữ liệu PostgreSQL 15+, biến đổi & kiểm soát chất lượng bằng dbt Core, SCD Type 2 kèm point-in-time join, điều phối bằng Apache Airflow (`LocalExecutor`), CI với GitHub Actions và dashboard phân tích trên Power BI.

## 1. Bài toán nghiệp vụ

Hệ thống phục vụ đội vận hành, quản lý người bán và đội phân tích với 4 nhóm câu hỏi cốt lõi:

1. Tỷ lệ giao trễ và số đơn quá hạn đang mở (`backlog/overdue`) biến động thế nào theo thời gian, vùng địa lý và người bán?
2. Đơn hàng bị chậm chủ yếu ở khâu nào: duyệt đơn, người bán bàn giao hãng vận chuyển hay vận chuyển tới khách?
3. Giao trễ đi kèm điểm đánh giá (`review_score`) thấp đến mức nào?
4. Người bán và ngành hàng nào đóng góp doanh thu (GMV) và giá trị thanh toán nhiều nhất?

## 2. Kiến trúc hệ thống

```mermaid
flowchart LR
  A["CSV Olist"] --> B["Simulator (Python)"]
  B --> C[("Postgres OLTP")]
  C --> D["Debezium"] --> E["Kafka (KRaft)"] --> F["Consumer"]
  F --> G[("Postgres DWH: raw")]
  G --> H["dbt staging"] --> I["dbt intermediate"] --> J["dbt marts / v_bi_*"]
  J --> K["Power BI"]
  L["Airflow (LocalExecutor)"] -.điều phối & backfill.-> H
```

| Thành phần | Công cụ | Vai trò |
|---|---|---|
| Nguồn dữ liệu | PostgreSQL 15 | OLTP nguồn hỗ trợ `wal_level=logical` và `REPLICA IDENTITY FULL` cho CDC |
| CDC & Streaming | Debezium + Kafka (KRaft) | Bắt `INSERT`, `UPDATE`, `DELETE`, tách biệt OLTP và DWH |
| Kho dữ liệu | PostgreSQL 15 | Lưu trữ 4 tầng `raw` → `staging` → `intermediate` → `marts` và lớp view `v_bi_*` |
| Biến đổi & Chất lượng | dbt Core | SQL có quản lý phiên bản, lineage, incremental và bộ test tự động |
| Điều phối | Apache Airflow (`LocalExecutor`) | Lập lịch chạy, retry và backfill theo khoảng ngày qua `params` |
| Đóng gói | Docker Compose | Dựng lại toàn bộ môi trường cục bộ theo profile gọn nhẹ RAM |
| CI | GitHub Actions | Lint mã nguồn, kiểm tra parse và kiểm thử dbt trên PostgreSQL service |
| Trực quan hóa | Power BI | Báo cáo vận hành, giao vận, người bán và chất lượng dịch vụ |

> **Đánh đổi kiến trúc:** Với quy mô ~100k đơn của bộ Olist, batch watermark là đủ. Kafka và Debezium được tích hợp nhằm xử lý và kiểm chứng bài toán CDC thực tế: cập nhật/xóa bản ghi, message đến trễ, trùng lặp và đảm bảo tính idempotent đầu-cuối.

## 3. Điểm nổi bật kỹ thuật

- **Idempotency hai tầng:** Tầng `raw` chặn đọc trùng offset bằng `UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)` kết hợp `ON CONFLICT DO NOTHING` (consumer chỉ commit offset sau khi ghi DB thành công). Tầng `staging` loại message trùng do producer gửi lại bằng `ROW_NUMBER()` theo khóa nguồn và `_lsn DESC, _ts_ms DESC, _kafka_offset DESC`.
- **Soft-delete xuyên tầng:** Không lọc `_op <> 'd'` quá sớm ở `staging`; cờ `is_deleted` được truyền xuống `marts` để model incremental (`delete+insert`) cập nhật bản ghi bị xóa thay vì để lại bản ghi ma. Lớp view `v_bi_*` lọc `WHERE NOT is_deleted` cho Power BI.
- **Xử lý late-arriving data & race condition:** Model incremental lọc theo `_ingested_at` (kèm lookback 10 phút) thay vì `order_purchase_timestamp`, đồng thời mở rộng điều kiện cho `customers` đến sau để tránh sót khóa `customer_unique_id`.
- **SCD Type 2 từ log CDC & Point-in-time join:** Không dùng `dbt snapshot` (vốn ghi hiệu lực theo giờ chạy thật), mà dựng `valid_from` / `valid_to` từ log thay đổi kèm `IS DISTINCT FROM` để loại update rác. Join nửa mở `[valid_from, valid_to)` giúp đơn hàng lịch sử (2016–2018) khớp đúng phiên bản người bán/sản phẩm tại thời điểm mua.
- **Đồng hồ mô phỏng (`sim_clock`):** Quản lý thời điểm nghiệp vụ thống nhất giữa OLTP và DWH để tính đúng `is_overdue` và lịch sử SCD2.
- **Backfill có tham số:** Airflow DAG truyền `start_date`, `end_date` vào dbt `vars` để chạy lại an toàn theo khoảng ngày.

## 4. Mô hình dữ liệu

| Lớp | Vai trò & thành phần chính |
|---|---|
| `raw` | Giữ nguyên payload nguồn + metadata CDC (`_ingested_at`, `_op`, `_lsn`, `_ts_ms`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`) |
| `staging` | Ép kiểu, đổi tên, dedup theo khóa & `_lsn`, giữ cờ `is_deleted`; chuẩn hóa `stg_sim_clock` (1 dòng duy nhất) |
| `intermediate` | Xử lý grain trung gian (`int_order_payments_agg`, `int_order_reviews_dedup`, `int_geo_normalized`) |
| `marts` | `fct_orders`, `fct_order_items` (denormalize `order_status`), `fct_payments`, `fct_reviews`, `dim_customer`, `dim_seller` (SCD2), `dim_product` (SCD2), `dim_date`, `dim_geo` |
| `v_bi_*` | Lớp view sạch phục vụ Power BI (`v_bi_fct_orders` kèm `is_overdue`, `v_bi_fct_order_items`) |

## 5. Cấu trúc thư mục

```text
.
├── .env.example
├── .gitignore
├── .github/workflows/ci.yml
├── docker-compose.yml
├── requirements.txt
├── data/raw/                       # Chứa 9 file CSV Olist (không commit)
├── sql/
│   ├── oltp/01_init_oltp.sql       # Schema OLTP, sim_clock, REPLICA IDENTITY FULL
│   └── dwh/01_init_dwh.sql         # Schema raw/staging/intermediate/marts
├── debezium/
│   └── register_connector.json     # Cấu hình Debezium Postgres Connector
├── simulator/                      # Mô phỏng sự kiện OLTP & sim_clock
├── ingestion/                      # Profile dữ liệu CSV, batch loader, Kafka consumer
├── dags/                           # Airflow DAG điều phối & backfill
├── dbt/
│   ├── models/{staging,intermediate,marts}
│   ├── macros/
│   └── tests/fixtures/
├── powerbi/                        # Tài liệu mô hình ngữ nghĩa & thiết kế dashboard
└── docs/                           # Tài liệu kỹ thuật bổ sung
```

## 6. Cài đặt & vận hành

### 6.1. Cấu hình môi trường
```bash
cp .env.example .env
# Cập nhật mật khẩu trong .env trước khi khởi động dịch vụ

python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux:        source .venv/bin/activate
pip install -r requirements.txt
```

### 6.2. Tải dữ liệu nguồn
Tải bộ dữ liệu **Brazilian E-Commerce Public Dataset by Olist** (`olistbr/brazilian-ecommerce`) từ Kaggle và giải nén 9 file CSV vào `data/raw/`.

```bash
# Kiểm tra đủ file dữ liệu nguồn
python -m ingestion.profile_data
```

### 6.3. Khởi động hạ tầng theo Docker Compose profile
Hệ thống chia thành 3 profile để tối ưu RAM (~8 GB RAM trống):

```bash
# Chỉ PostgreSQL OLTP (:5433) và DWH (:5434) cho batch & dbt
docker compose --profile batch up -d

# Bật thêm Airflow LocalExecutor (:8080) để điều phối & backfill
docker compose --profile airflow up -d

# Bật thêm Kafka KRaft (:9092) và Debezium Connect (:8083) cho luồng CDC
docker compose --profile cdc up -d
```

Đăng ký Debezium connector sau khi cụm `cdc` ở trạng thái healthy:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium/register_connector.json
```

### 6.4. Cấu hình & chạy dbt
```bash
cp dbt/profiles.yml.example dbt/profiles.yml
# Đảm bảo các biến môi trường DWH_DB_* đã được thiết lập
cd dbt
dbt debug
dbt build
```

## 7. Data Quality & CI

- **Kiểm tra mức chặn (`error`):** khóa chính (`unique`, `not_null`), khóa ngoại, đối soát tổng `price` giữa `fct_order_items` và `stg_order_items` (tránh fan-out), không tồn tại khóa `'-1'` ngoài dự kiến, khoảng hiệu lực SCD2 không chồng lấp, và `stg_sim_clock` luôn có đúng 1 dòng.
- **Kiểm tra mức cảnh báo (`warn`):** đối soát `SUM(price + freight_value)` vs `SUM(payment_value)`, tỷ lệ `is_timeline_valid = FALSE`, đơn `delivered` thiếu ngày giao khách, và `dbt source freshness`.
- **CI (`.github/workflows/ci.yml`):** tự động chạy lint Python (`ruff`), khởi tạo schema DWH trên container PostgreSQL 15 và xác thực project dbt mỗi khi push hoặc mở pull request.

## 8. Dashboard Power BI

Chi tiết mô hình ngữ nghĩa (Star Schema), định nghĩa KPI, công thức DAX mẫu và bố cục 4 trang báo cáo nằm tại [powerbi/README.md](powerbi/README.md).

## 9. Dữ liệu & giấy phép

Bộ dữ liệu Olist thuộc quyền phát hành của Olist trên Kaggle theo giấy phép **CC BY-NC-SA 4.0** (chỉ sử dụng cho mục đích phi thương mại và ghi nguồn đầy đủ). Dữ liệu thô (`data/raw/*.csv`) và thông tin nhạy cảm (`.env`) được loại trừ khỏi repository qua `.gitignore`.
