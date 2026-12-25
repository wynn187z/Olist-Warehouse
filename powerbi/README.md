# Power BI Dashboard — Olist E-Commerce & Logistics

Tài liệu thiết kế tầng ngữ nghĩa (semantic model), định nghĩa KPI và bố cục báo cáo cho dashboard phân tích vận hành sàn thương mại điện tử Olist.

## 1. Đối tượng sử dụng & Mục tiêu

- **Quản lý vận hành:** theo dõi tỷ lệ giao trễ, lượng đơn quá hạn đang mở (`backlog/overdue`) và điểm nghẽn thời gian theo từng khâu.
- **Quản lý người bán:** nhận diện người bán và ngành hàng đóng góp GMV cao, đồng thời kiểm soát nhóm có tỷ lệ giao trễ bất thường.
- **Đội phân tích:** đối soát GMV với tổng giá trị thanh toán và đánh giá mối tương quan giữa giao trễ và điểm hài lòng khách hàng.

## 2. Kết nối dữ liệu

Kết nối trực tiếp tới **PostgreSQL DWH** (`localhost:5434`, database `olist_dwh`), **chỉ import các view sạch `v_bi_*` và bảng `dim_*`**:

| Vai trò | Đối tượng PostgreSQL | Grain |
|---|---|---|
| Fact (đơn hàng) | `marts.v_bi_fct_orders` | 1 đơn hàng (`order_id`) — đã lọc `NOT is_deleted`, có sẵn `is_overdue` |
| Fact (chi tiết sản phẩm) | `marts.v_bi_fct_order_items` | 1 dòng sản phẩm (`order_id, order_item_id`) — đã lọc `NOT is_deleted`, có sẵn `order_status` |
| Dimension | `marts.dim_date` | 1 ngày (`date_day`) |
| Dimension | `marts.dim_customer` | 1 khách hàng (`customer_unique_id`) |
| Dimension | `marts.dim_seller` | 1 phiên bản người bán (`seller_sk`, SCD Type 2) |
| Dimension | `marts.dim_product` | 1 phiên bản sản phẩm (`product_sk`, SCD Type 2) |
| Dimension | `marts.dim_geo` | 1 mã vùng (`zip_code_prefix`, tọa độ trung vị) |

*(Khi cần phân tích chi tiết phương thức thanh toán hoặc nội dung đánh giá, bổ sung `marts.fct_payments` và `marts.fct_reviews` đã lọc `NOT is_deleted`.)*

## 3. Quy ước mô hình ngữ nghĩa (Star Schema)

- Thiết lập quan hệ **1:N một chiều (Single cross-filter direction)** từ `dim_*` xuống `v_bi_fct_*`:
  - `dim_date[date_day]` 1 → * `v_bi_fct_orders[purchase_date]`
  - `dim_date[date_day]` 1 → * `v_bi_fct_order_items[purchase_date]`
  - `dim_customer[customer_unique_id]` 1 → * `v_bi_fct_orders[customer_unique_id]`
  - `dim_geo[zip_code_prefix]` 1 → * `v_bi_fct_orders[delivery_zip_code_prefix]`
  - `dim_seller[seller_sk]` 1 → * `v_bi_fct_order_items[seller_sk]`
  - `dim_product[product_sk]` 1 → * `v_bi_fct_order_items[product_sk]`
- **Không nối fact-to-fact** giữa `v_bi_fct_orders` và `v_bi_fct_order_items`. Thuộc tính `order_status` đã được denormalize sẵn trên `v_bi_fct_order_items` để lọc đơn hợp lệ khi tính GMV mà không gây fan-out hoặc vòng lặp lọc.

## 4. Định nghĩa KPI & DAX tham chiếu

| KPI | Định nghĩa (trên tập `NOT is_deleted`) |
|---|---|
| **GMV** | Tổng `price`, loại trừ đơn `canceled` và `unavailable` |
| **Tổng giá trị thanh toán** | Tổng `payment_value` (đối chiếu với `price + freight_value`) |
| **AOV** | `GMV` chia cho số đơn hợp lệ có phát sinh sản phẩm (`COUNT(DISTINCT order_id)` trên tập tính GMV) |
| **Tỷ lệ giao trễ (Late Rate)** | Số đơn `is_late = TRUE` / số đơn đã có ngày giao (`order_delivered_customer_date IS NOT NULL`) |
| **Tỷ lệ đơn quá hạn (Overdue Rate)** | Số đơn `is_overdue = TRUE` / tổng đơn đang xử lý và đang giao |
| **Thời gian theo khâu (P50 / P90)** | Trung vị và phân vị 90 của `approve_days`, `handling_days`, `shipping_days` (chỉ tính trên `is_timeline_valid = TRUE`) |
| **Điểm đánh giá** | Trung bình `review_score`, tách riêng nhóm giao trễ và giao đúng hạn |

```dax
GMV =
CALCULATE(
    SUM(v_bi_fct_order_items[price]),
    NOT v_bi_fct_order_items[order_status] IN {"canceled", "unavailable"}
)

Valid Orders With Items =
CALCULATE(
    DISTINCTCOUNT(v_bi_fct_order_items[order_id]),
    NOT v_bi_fct_order_items[order_status] IN {"canceled", "unavailable"}
)

AOV = DIVIDE([GMV], [Valid Orders With Items])

Late Rate =
VAR DeliveredOrders =
    CALCULATE(
        COUNTROWS(v_bi_fct_orders),
        NOT ISBLANK(v_bi_fct_orders[order_delivered_customer_date])
    )
VAR LateOrders =
    CALCULATE(
        COUNTROWS(v_bi_fct_orders),
        v_bi_fct_orders[is_late] = TRUE()
    )
RETURN DIVIDE(LateOrders, DeliveredOrders)

Overdue Backlog =
CALCULATE(
    COUNTROWS(v_bi_fct_orders),
    v_bi_fct_orders[is_overdue] = TRUE()
)

Shipping P50 =
CALCULATE(
    PERCENTILEX.INC(v_bi_fct_orders, v_bi_fct_orders[shipping_days], 0.5),
    v_bi_fct_orders[is_timeline_valid] = TRUE()
)

Shipping P90 =
CALCULATE(
    PERCENTILEX.INC(v_bi_fct_orders, v_bi_fct_orders[shipping_days], 0.9),
    v_bi_fct_orders[is_timeline_valid] = TRUE()
)
```

## 5. Cấu trúc 4 trang báo cáo

| Trang | Thành phần trực quan chính |
|---|---|
| **1. Tổng quan** | Thẻ KPI (`GMV`, `AOV`, `Late Rate`, `Overdue Backlog`); biểu đồ đường xu hướng GMV và tỷ lệ giao trễ theo tháng |
| **2. Giao vận** | Biểu đồ cột so sánh P50/P90 thời gian từng khâu (`approve_days`, `handling_days`, `shipping_days`); bản đồ tỷ lệ giao trễ theo bang |
| **3. Người bán** | Bảng xếp hạng GMV và tỷ lệ giao trễ; bộ lọc ngưỡng tối thiểu (ví dụ `>= 20` đơn) để loại nhiễu mẫu nhỏ |
| **4. Chất lượng** | Histogram phân phối số ngày giao; so sánh điểm `review_score` theo mức độ trễ (`0 ngày`, `1–3 ngày`, `4–7 ngày`, `> 7 ngày`) |

> **Lưu ý phân tích:** Chênh lệch điểm đánh giá giữa đơn giao trễ và giao đúng hạn phản ánh mối **tương quan** trên dữ liệu lịch sử, chưa đủ cơ sở để kết luận nhân quả.
