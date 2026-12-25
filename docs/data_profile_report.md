# Báo cáo Profile Dữ liệu Olist

- **Nguồn dữ liệu:** `D:\Olist-Warehouse\data\raw`
- **Thời điểm chạy:** `2026-12-25 15:45:23`
- **Số file CSV:** `9/9`

## Tóm tắt phát hiện chính

- `olist_products_dataset.csv` có tên cột sai chính tả từ nguồn Kaggle: `product_description_lenght`, `product_name_lenght` (cần đối chiếu khi tạo DDL `sql/oltp/01_init_oltp.sql`, `sql/dwh/01_init_dwh.sql` và chuẩn hóa lại ở tầng `staging`).
- Có **8** đơn `order_status = 'delivered'` nhưng thiếu `order_delivered_customer_date`.
- Có **6** đơn chưa phải `delivered` nhưng đã có `order_delivered_customer_date`.
- `order_reviews`: **789** `review_id` dùng chung cho nhiều `order_id` và **547** `order_id` có nhiều `review_id`.
- `geolocation`: **8,556/19,015** mã vùng (45.00%) có nhiều cách viết tên thành phố (`geolocation_city`).
- Khóa ngoại `products.product_category_name (non-null) → translation` có **13** dòng (2 giá trị duy nhất) không khớp bảng cha.
- Có **775** đơn trong `orders` không có bản ghi nào ở `order_items` (`unavailable`: 603, `canceled`: 164, `created`: 5, `invoiced`: 2, `shipped`: 1).
- Có **1** đơn trong `orders` không có bản ghi thanh toán.
- Tổng số đơn có `is_timeline_valid = FALSE` (đảo ngược ở 1 trong 3 khâu): **1,382/99,441** (1.39%).
- Đối soát thanh toán: tổng `payment_value` lệch **165,318.88** so với tổng `price + freight_value` (lệch > 0.01: **381** đơn; chỉ có payments: **775**; chỉ có items: **1**).
- `geolocation` có **29** tọa độ nằm ngoài khung địa lý Brazil (củng cố quyết định dùng trung vị `lat`/`lng` cho `dim_geo`).
- Các tháng biên có < 100 đơn hàng: `2016-09`, `2016-12`, `2018-09`, `2018-10` (cần lưu ý lọc khi vẽ biểu đồ xu hướng theo tháng để tránh rơi giả tạo).

## 1. Số dòng, dung lượng & schema

| File | Số dòng | Số cột | Dung lượng |
| --- | --- | --- | --- |
| `olist_orders_dataset.csv` | 99,441 | 8 | 16.84 MB |
| `olist_order_items_dataset.csv` | 112,650 | 7 | 14.72 MB |
| `olist_order_payments_dataset.csv` | 103,886 | 5 | 5.51 MB |
| `olist_order_reviews_dataset.csv` | 99,224 | 7 | 13.78 MB |
| `olist_customers_dataset.csv` | 99,441 | 5 | 8.62 MB |
| `olist_sellers_dataset.csv` | 3,095 | 4 | 0.17 MB |
| `olist_products_dataset.csv` | 32,951 | 9 | 2.27 MB |
| `olist_geolocation_dataset.csv` | 1,000,163 | 5 | 58.44 MB |
| `product_category_name_translation.csv` | 71 | 2 | 0.00 MB |

### Chi tiết cột & kiểu dữ liệu thực tế
- **`olist_orders_dataset.csv`:** `order_id` (object), `customer_id` (object), `order_status` (object), `order_purchase_timestamp` (datetime64[ns]), `order_approved_at` (datetime64[ns]), `order_delivered_carrier_date` (datetime64[ns]), `order_delivered_customer_date` (datetime64[ns]), `order_estimated_delivery_date` (datetime64[ns])
- **`olist_order_items_dataset.csv`:** `order_id` (object), `order_item_id` (int64), `product_id` (object), `seller_id` (object), `shipping_limit_date` (datetime64[ns]), `price` (float64), `freight_value` (float64)
- **`olist_order_payments_dataset.csv`:** `order_id` (object), `payment_sequential` (int64), `payment_type` (object), `payment_installments` (int64), `payment_value` (float64)
- **`olist_order_reviews_dataset.csv`:** `review_id` (object), `order_id` (object), `review_score` (int64), `review_comment_title` (object), `review_comment_message` (object), `review_creation_date` (datetime64[ns]), `review_answer_timestamp` (datetime64[ns])
- **`olist_customers_dataset.csv`:** `customer_id` (object), `customer_unique_id` (object), `customer_zip_code_prefix` (object), `customer_city` (object), `customer_state` (object)
- **`olist_sellers_dataset.csv`:** `seller_id` (object), `seller_zip_code_prefix` (object), `seller_city` (object), `seller_state` (object)
- **`olist_products_dataset.csv`:** `product_id` (object), `product_category_name` (object), `product_name_lenght` (float64), `product_description_lenght` (float64), `product_photos_qty` (float64), `product_weight_g` (float64), `product_length_cm` (float64), `product_height_cm` (float64), `product_width_cm` (float64)
- **`olist_geolocation_dataset.csv`:** `geolocation_zip_code_prefix` (object), `geolocation_lat` (float64), `geolocation_lng` (float64), `geolocation_city` (object), `geolocation_state` (object)
- **`product_category_name_translation.csv`:** `product_category_name` (object), `product_category_name_english` (object)

- **Parse timestamp:** không có lỗi chuyển đổi trên tất cả cột thời gian.

## 2. Tỷ lệ NULL & mốc giao hàng theo trạng thái

### Cột có giá trị NULL (> 0)
| File | Cột | Số NULL | Tỷ lệ |
| --- | --- | --- | --- |
| `olist_orders_dataset.csv` | `order_approved_at` | 160 | 0.16% |
| `olist_orders_dataset.csv` | `order_delivered_carrier_date` | 1,783 | 1.79% |
| `olist_orders_dataset.csv` | `order_delivered_customer_date` | 2,965 | 2.98% |
| `olist_order_reviews_dataset.csv` | `review_comment_title` | 87,656 | 88.34% |
| `olist_order_reviews_dataset.csv` | `review_comment_message` | 58,247 | 58.70% |
| `olist_products_dataset.csv` | `product_category_name` | 610 | 1.85% |
| `olist_products_dataset.csv` | `product_name_lenght` | 610 | 1.85% |
| `olist_products_dataset.csv` | `product_description_lenght` | 610 | 1.85% |
| `olist_products_dataset.csv` | `product_photos_qty` | 610 | 1.85% |
| `olist_products_dataset.csv` | `product_weight_g` | 2 | 0.01% |
| `olist_products_dataset.csv` | `product_length_cm` | 2 | 0.01% |
| `olist_products_dataset.csv` | `product_height_cm` | 2 | 0.01% |
| `olist_products_dataset.csv` | `product_width_cm` | 2 | 0.01% |

### Tỷ lệ NULL các mốc thời gian theo `order_status`
| order_status | Số đơn | purchase | approved | carrier | customer | estimated |
| --- | --- | --- | --- | --- | --- | --- |
| `approved` | 2 | 0.00% | 0.00% | 100.00% | 100.00% | 0.00% |
| `canceled` | 625 | 0.00% | 22.56% | 88.00% | 99.04% | 0.00% |
| `created` | 5 | 0.00% | 100.00% | 100.00% | 100.00% | 0.00% |
| `delivered` | 96,478 | 0.00% | 0.01% | 0.00% | 0.01% | 0.00% |
| `invoiced` | 314 | 0.00% | 0.00% | 100.00% | 100.00% | 0.00% |
| `processing` | 301 | 0.00% | 0.00% | 100.00% | 100.00% | 0.00% |
| `shipped` | 1,107 | 0.00% | 0.00% | 0.00% | 100.00% | 0.00% |
| `unavailable` | 609 | 0.00% | 0.00% | 100.00% | 100.00% | 0.00% |

- Đơn `delivered` thiếu `order_delivered_customer_date`: **8**
- Đơn khác `delivered` nhưng có `order_delivered_customer_date`: **6**

## 3. Khóa chính & quan hệ đặc thù

| File | Khóa dự kiến | Số dòng | Trùng khóa |
| --- | --- | --- | --- |
| `olist_orders_dataset.csv` | `order_id` | 99,441 | 0 dòng thừa (0 dòng liên quan) |
| `olist_order_items_dataset.csv` | `order_id`, `order_item_id` | 112,650 | 0 dòng thừa (0 dòng liên quan) |
| `olist_order_payments_dataset.csv` | `order_id`, `payment_sequential` | 103,886 | 0 dòng thừa (0 dòng liên quan) |
| `olist_order_reviews_dataset.csv` | `review_id`, `order_id` | 99,224 | 0 dòng thừa (0 dòng liên quan) |
| `olist_customers_dataset.csv` | `customer_id` | 99,441 | 0 dòng thừa (0 dòng liên quan) |
| `olist_sellers_dataset.csv` | `seller_id` | 3,095 | 0 dòng thừa (0 dòng liên quan) |
| `olist_products_dataset.csv` | `product_id` | 32,951 | 0 dòng thừa (0 dòng liên quan) |
| `olist_geolocation_dataset.csv` | (không có PK duy nhất) | 1,000,163 | - |
| `product_category_name_translation.csv` | `product_category_name` | 71 | 0 dòng thừa (0 dòng liên quan) |

### Quan hệ đặc thù
- **`order_reviews`:** 789 `review_id` gắn với > 1 `order_id` (max 3); 547 `order_id` có > 1 `review_id` (max 3).
- **`customers`:** 99,441 `customer_id` ánh xạ về 96,096 `customer_unique_id`; 2,997 khách (3.12%) có > 1 đơn hàng.
- **`geolocation`:** 1,000,163 dòng trên 19,015 `zip_code_prefix` (tối đa 1,146 dòng/mã vùng); 8,556 mã vùng (45.00%) có > 1 biến thể tên thành phố.

## 4. Khóa ngoại mồ côi & độ phủ dữ liệu

### Khóa ngoại mồ côi
| Quan hệ | Số dòng kiểm tra | Số mồ côi | Tỷ lệ |
| --- | --- | --- | --- |
| orders.customer_id → customers.customer_id | 99,441 | 0 | 0.00% |
| order_items.order_id → orders.order_id | 112,650 | 0 | 0.00% |
| order_items.product_id → products.product_id | 112,650 | 0 | 0.00% |
| order_items.seller_id → sellers.seller_id | 112,650 | 0 | 0.00% |
| order_payments.order_id → orders.order_id | 103,886 | 0 | 0.00% |
| order_reviews.order_id → orders.order_id | 99,224 | 0 | 0.00% |
| products.product_category_name (non-null) → translation | 32,341 | 13 | 0.04% |

### Độ phủ chiều ngược
- Đơn trong `orders` không có dòng ở `order_items`: **775** (`unavailable`: 603, `canceled`: 164, `created`: 5, `invoiced`: 2, `shipped`: 1).
- Đơn trong `orders` không có dòng ở `order_payments`: **1**.
- `customers` có mã vùng không xuất hiện trong `geolocation`: **278** (0.28%).
- `sellers` có mã vùng không xuất hiện trong `geolocation`: **7** (0.23%).

## 5. Mốc thời gian đảo ngược (timeline)

| Cặp mốc kiểm tra | Số đơn đủ cả 2 mốc | Số đơn đảo ngược | Tỷ lệ |
| --- | --- | --- | --- |
| `approved < purchase` | 99,281 | 0 | 0.00% |
| `carrier < approved` | 97,644 | 1,359 | 1.39% |
| `customer < carrier` | 96,475 | 23 | 0.02% |
| `customer < purchase` | 96,476 | 0 | 0.00% |

- Tổng số đơn `is_timeline_valid = FALSE` (vi phạm 1 trong 3 khâu `approve`, `handling`, `shipping`): **1,382** (1.39%).

## 6. Đối soát thanh toán vs đơn hàng

| Chỉ số tổng | Giá trị |
| --- | --- |
| Tổng `price` | 13,591,643.70 |
| Tổng `freight_value` | 2,251,909.54 |
| Tổng `price + freight_value` | 15,843,553.24 |
| Tổng `payment_value` | 16,008,872.12 |
| Chênh lệch (`payment - expected`) | 165,318.88 |

### Phân nhóm sai lệch theo đơn
| Nhóm | Số đơn | Tỷ lệ |
| --- | --- | --- |
| Khớp (`|diff| <= 0.01`) | 98,284 | 98.84% |
| Lệch nhỏ (`0.01 < |diff| <= 1.00`) | 132 | 0.13% |
| Lệch vừa (`1.00 < |diff| <= 10.00`) | 151 | 0.15% |
| Lệch lớn (`|diff| > 10.00`) | 98 | 0.10% |
| Chỉ có trong `order_items` | 1 | 0.00% |
| Chỉ có trong `order_payments` | 775 | 0.78% |

### Top 5 đơn chênh lệch lớn nhất
| order_id | price + freight | payment_value | diff |
| --- | --- | --- | --- |
| `ce6d150fb29ada17d2082f4847107665` | 1,403.66 | 1,586.47 | 182.81 |
| `6e5fe7366a2e1bfbf3257dba0af1267f` | 287.91 | 406.92 | 119.01 |
| `70b742795bc441e94a44a084b6d9ce7a` | 466.93 | 578.82 | 111.89 |
| `996c7e73600ad3723e8627ab7bef81e4` | 587.90 | 664.43 | 76.53 |
| `70b7e94ea46d3e8b5bc12a50186edaf0` | 213.15 | 274.84 | 61.69 |

## 7. Phân phối, outlier & tọa độ địa lý

| Chỉ số | Số dòng | Min | P01 | P50 | P90 | P99 | Max | <= 0 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `price` | 112,650 | 0.85 | 9.99 | 74.99 | 229.80 | 890.00 | 6,735.00 | 0 |
| `freight_value` | 112,650 | 0.00 | 4.42 | 16.26 | 34.04 | 84.52 | 409.68 | 383 |
| `payment_value` | 103,886 | 0.00 | 6.69 | 100.00 | 297.27 | 1,039.92 | 13,664.08 | 9 |
| `payment_installments` | 103,886 | 0.00 | 1.00 | 1.00 | 8.00 | 10.00 | 24.00 | 2 |
| `approve_days` (>=0) | 99,281 | 0.00 | 0.00 | 0.01 | 1.44 | 3.76 | 187.88 | 1,296 |
| `handling_days` (>=0) | 96,285 | 0.00 | 0.08 | 1.85 | 6.03 | 17.21 | 125.76 | 0 |
| `shipping_days` (>=0) | 96,452 | 0.00 | 0.82 | 7.10 | 18.90 | 40.98 | 205.19 | 9 |
| `total_delivery_days` (>=0) | 96,476 | 0.53 | 1.83 | 10.22 | 23.10 | 46.05 | 209.63 | 0 |

- Tọa độ `geolocation` ngoài khung Brazil (`lat` ∈ [-35.0, 6.0], `lng` ∈ [-75.0, -30.0]): **29** (0.00%).

## 8. Phân bố theo tháng & biên dữ liệu

- Khoảng thời gian `order_purchase_timestamp`: **`2016-09-04 21:15:19`** → **`2018-10-17 17:30:18`**.

| Tháng | Tổng đơn | Đã giao | Giao trễ | Tỷ lệ trễ | GMV (loại canceled/unavailable) |
| --- | --- | --- | --- | --- | --- |
| 2016-09 | 4 | 1 | 1 | 100.00% | 207.86 |
| 2016-10 | 324 | 270 | 2 | 0.74% | 44,507.30 |
| 2016-12 | 1 | 1 | 0 | 0.00% | 10.90 |
| 2017-01 | 800 | 750 | 22 | 2.93% | 120,098.27 |
| 2017-02 | 1,780 | 1,653 | 49 | 2.96% | 244,959.35 |
| 2017-03 | 2,682 | 2,546 | 116 | 4.56% | 368,341.32 |
| 2017-04 | 2,404 | 2,303 | 151 | 6.56% | 353,842.98 |
| 2017-05 | 3,700 | 3,545 | 106 | 2.99% | 503,159.19 |
| 2017-06 | 3,245 | 3,135 | 95 | 3.03% | 429,916.61 |
| 2017-07 | 4,026 | 3,872 | 108 | 2.79% | 492,287.30 |
| 2017-08 | 4,331 | 4,193 | 122 | 2.91% | 568,245.79 |
| 2017-09 | 4,285 | 4,150 | 182 | 4.39% | 621,415.91 |
| 2017-10 | 4,631 | 4,478 | 187 | 4.18% | 660,179.62 |
| 2017-11 | 7,544 | 7,288 | 904 | 12.40% | 1,003,862.14 |
| 2017-12 | 5,673 | 5,513 | 411 | 7.46% | 742,183.79 |
| 2018-01 | 7,269 | 7,069 | 403 | 5.70% | 945,456.29 |
| 2018-02 | 6,728 | 6,556 | 927 | 14.14% | 837,895.43 |
| 2018-03 | 7,211 | 7,003 | 1,328 | 18.96% | 981,051.06 |
| 2018-04 | 6,939 | 6,798 | 306 | 4.50% | 993,592.98 |
| 2018-05 | 6,873 | 6,749 | 443 | 6.56% | 992,871.75 |
| 2018-06 | 6,167 | 6,096 | 71 | 1.16% | 863,265.53 |
| 2018-07 | 6,292 | 6,156 | 208 | 3.38% | 878,044.27 |
| 2018-08 | 6,512 | 6,351 | 393 | 6.19% | 848,860.10 |
| 2018-09 | 16 | 0 | 0 | 0.00% | 145.00 |
| 2018-10 | 4 | 0 | 0 | 0.00% | 0.00 |
