-- Dữ liệu mẫu tổng hợp nhỏ (synthetic) phục vụ CI chạy đầy đủ `dbt build --target ci`
-- KHÔNG dùng dữ liệu CSV Kaggle thật. Chạy idempotent với ON CONFLICT DO NOTHING.
-- Đặt tại sql/ci/ (ngoài dbt/tests/) để dbt không parse nhầm thành singular test.

-- 1. sim_clock (2 dòng: batch cũ + CDC mới hơn -> stg_sim_clock còn đúng 1 dòng)
INSERT INTO raw.sim_clock (
    id, sim_now, _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    (1, TIMESTAMP '2018-01-31 23:59:59', 'r', 0,   1517443199000, 'batch',                 0, 1),
    (1, TIMESTAMP '2018-03-10 12:00:00', 'u', 500, 1520683200000, 'olist.public.sim_clock', 0, 1)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 2. Bản dịch ngành hàng
INSERT INTO raw.raw_product_category_name_translation (
    product_category_name, product_category_name_english, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('beleza_saude',  'health_beauty',  TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 1),
    ('esporte_lazer', 'sports_leisure', TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 2)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 3. Geolocation (biến thể dấu tiếng Bồ Đào Nha trên cùng mã vùng 01001)
INSERT INTO raw.raw_geolocation (
    geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('01001', -23.5505, -46.6333, 'são paulo',      'sp', TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 1),
    ('01001', -23.5508, -46.6335, 'sao paulo',      'SP', TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 2),
    ('01001', -23.5502, -46.6331, 'sao paulo',      'SP', TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 3),
    ('20040', -22.9068, -43.1729, 'rio de janeiro', 'RJ', TIMESTAMP '2018-01-01 00:00:00', 'r', 0, 1514764800000, 'batch', 0, 4)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 4. Customers (3 customer_id ánh xạ về 2 customer_unique_id + 1 bản ghi duplicate)
INSERT INTO raw.raw_customers (
    customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_cust_1', 'ci_uniq_1', '01001', 'sao paulo',      'SP', TIMESTAMP '2018-01-01 00:00:00', 'r', 0,   1514764800000, 'batch',                  0, 1),
    ('ci_cust_1', 'ci_uniq_1', '01001', 'sao paulo',      'SP', TIMESTAMP '2018-01-01 00:00:00', 'c', 10,  1514764810000, 'olist.public.customers', 0, 1),
    ('ci_cust_2', 'ci_uniq_1', '01001', 'sao paulo',      'SP', TIMESTAMP '2018-02-01 00:00:00', 'r', 0,   1517443200000, 'batch',                  0, 2),
    ('ci_cust_3', 'ci_uniq_2', '20040', 'rio de janeiro', 'RJ', TIMESTAMP '2018-01-10 00:00:00', 'r', 0,   1515542400000, 'batch',                  0, 3)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 5. Sellers (ci_seller_1 có v1, 1 no-op update, v2; ci_seller_del bị xóa tại 2018-03-01)
INSERT INTO raw.raw_sellers (
    seller_id, seller_zip_code_prefix, seller_city, seller_state, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_seller_1',   '01001', 'sao paulo',      'SP', TIMESTAMP '2018-01-01 00:00:00', 'r', 0,   1514764800000, 'batch',                0, 1),
    ('ci_seller_1',   '01001', 'sao paulo',      'SP', TIMESTAMP '2018-01-15 00:00:00', 'u', 120, 1515974400000, 'olist.public.sellers', 0, 1),
    ('ci_seller_1',   '13010', 'campinas',       'SP', TIMESTAMP '2018-02-01 00:00:00', 'u', 220, 1517443200000, 'olist.public.sellers', 0, 2),
    ('ci_seller_del', '20040', 'rio de janeiro', 'RJ', TIMESTAMP '2018-01-01 00:00:00', 'r', 0,   1514764800000, 'batch',                0, 2),
    ('ci_seller_del', '20040', 'rio de janeiro', 'RJ', TIMESTAMP '2018-03-01 00:00:00', 'd', 420, 1519862400000, 'olist.public.sellers', 0, 3)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 6. Products (ci_prod_1 có 2 version SCD2; ci_prod_2 có 1 version)
INSERT INTO raw.raw_products (
    product_id, product_category_name, product_name_lenght, product_description_lenght,
    product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_prod_1', 'beleza_saude',  40, 200, 2, 500.00, 20.00, 10.00, 15.00, TIMESTAMP '2018-01-01 00:00:00', 'r', 0,   1514764800000, 'batch',                 0, 1),
    ('ci_prod_1', 'esporte_lazer', 42, 220, 3, 650.00, 22.00, 11.00, 16.00, TIMESTAMP '2018-02-01 00:00:00', 'u', 230, 1517443200000, 'olist.public.products', 0, 1),
    ('ci_prod_2', 'beleza_saude',  30, 150, 1, 300.00, 15.00,  8.00, 10.00, TIMESTAMP '2018-01-01 00:00:00', 'r', 0,   1514764800000, 'batch',                 0, 2)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 7. Orders (đúng hạn, trễ, sau SCD2, quá hạn overdue, canceled, soft-delete, duplicate)
INSERT INTO raw.raw_orders (
    order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at,
    order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_ord_1',   'ci_cust_1', 'delivered', TIMESTAMP '2018-01-05 10:00:00', TIMESTAMP '2018-01-05 12:00:00', TIMESTAMP '2018-01-06 10:00:00', TIMESTAMP '2018-01-10 10:00:00', TIMESTAMP '2018-01-15 00:00:00', TIMESTAMP '2018-01-10 10:00:00', 'r', 0,   1515578400000, 'batch',               0, 1),
    ('ci_ord_1',   'ci_cust_1', 'delivered', TIMESTAMP '2018-01-05 10:00:00', TIMESTAMP '2018-01-05 12:00:00', TIMESTAMP '2018-01-06 10:00:00', TIMESTAMP '2018-01-10 10:00:00', TIMESTAMP '2018-01-15 00:00:00', TIMESTAMP '2018-01-10 10:00:00', 'c', 1,   1515578401000, 'olist.public.orders', 0, 1),
    ('ci_ord_2',   'ci_cust_3', 'delivered', TIMESTAMP '2018-01-10 09:00:00', TIMESTAMP '2018-01-10 11:00:00', TIMESTAMP '2018-01-12 09:00:00', TIMESTAMP '2018-01-25 09:00:00', TIMESTAMP '2018-01-20 00:00:00', TIMESTAMP '2018-01-25 09:00:00', 'r', 0,   1516870800000, 'batch',               0, 2),
    ('ci_ord_3',   'ci_cust_2', 'delivered', TIMESTAMP '2018-02-05 10:00:00', TIMESTAMP '2018-02-05 12:00:00', TIMESTAMP '2018-02-06 10:00:00', TIMESTAMP '2018-02-11 10:00:00', TIMESTAMP '2018-02-18 00:00:00', TIMESTAMP '2018-02-11 10:00:00', 'c', 250, 1518343200000, 'olist.public.orders', 0, 2),
    ('ci_ord_4',   'ci_cust_2', 'shipped',   TIMESTAMP '2018-02-15 10:00:00', TIMESTAMP '2018-02-15 11:00:00', TIMESTAMP '2018-02-16 10:00:00', NULL,                             TIMESTAMP '2018-02-28 00:00:00', TIMESTAMP '2018-02-16 10:00:00', 'c', 300, 1518775200000, 'olist.public.orders', 0, 3),
    ('ci_ord_5',   'ci_cust_1', 'canceled',  TIMESTAMP '2018-01-20 10:00:00', NULL,                             NULL,                             NULL,                             TIMESTAMP '2018-01-30 00:00:00', TIMESTAMP '2018-01-21 10:00:00', 'r', 0,   1516528800000, 'batch',               0, 3),
    ('ci_ord_del', 'ci_cust_1', 'processing', TIMESTAMP '2018-01-18 10:00:00', TIMESTAMP '2018-01-18 11:00:00', NULL,                            NULL,                             TIMESTAMP '2018-01-28 00:00:00', TIMESTAMP '2018-01-18 11:00:00', 'c', 150, 1516273200000, 'olist.public.orders', 0, 4),
    ('ci_ord_del', 'ci_cust_1', 'processing', TIMESTAMP '2018-01-18 10:00:00', TIMESTAMP '2018-01-18 11:00:00', NULL,                            NULL,                             TIMESTAMP '2018-01-28 00:00:00', TIMESTAMP '2018-01-18 11:00:00', 'd', 160, 1516276800000, 'olist.public.orders', 0, 5)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 8. Order items (gồm bản ghi tạo & xóa cho ci_ord_del)
INSERT INTO raw.raw_order_items (
    order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_ord_1',   1, 'ci_prod_1', 'ci_seller_1',   TIMESTAMP '2018-01-08 10:00:00', 100.00, 15.00, TIMESTAMP '2018-01-05 10:00:00', 'r', 0,   1515146400000, 'batch',                    0, 1),
    ('ci_ord_2',   1, 'ci_prod_2', 'ci_seller_del', TIMESTAMP '2018-01-13 09:00:00', 200.00, 20.00, TIMESTAMP '2018-01-10 09:00:00', 'r', 0,   1515574800000, 'batch',                    0, 2),
    ('ci_ord_3',   1, 'ci_prod_1', 'ci_seller_1',   TIMESTAMP '2018-02-08 10:00:00', 150.00, 18.00, TIMESTAMP '2018-02-05 10:00:00', 'c', 251, 1517824800000, 'olist.public.order_items', 0, 1),
    ('ci_ord_4',   1, 'ci_prod_1', 'ci_seller_1',   TIMESTAMP '2018-02-18 10:00:00', 120.00, 12.00, TIMESTAMP '2018-02-15 10:00:00', 'c', 301, 1518688800000, 'olist.public.order_items', 0, 2),
    ('ci_ord_5',   1, 'ci_prod_2', 'ci_seller_1',   TIMESTAMP '2018-01-23 10:00:00',  50.00, 10.00, TIMESTAMP '2018-01-20 10:00:00', 'r', 0,   1516442400000, 'batch',                    0, 3),
    ('ci_ord_del', 1, 'ci_prod_2', 'ci_seller_1',   TIMESTAMP '2018-01-21 10:00:00',  80.00,  8.00, TIMESTAMP '2018-01-18 10:00:00', 'c', 151, 1516269600000, 'olist.public.order_items', 0, 3),
    ('ci_ord_del', 1, 'ci_prod_2', 'ci_seller_1',   TIMESTAMP '2018-01-21 10:00:00',  80.00,  8.00, TIMESTAMP '2018-01-18 10:00:00', 'd', 161, 1516276801000, 'olist.public.order_items', 0, 4)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 9. Order payments (ci_ord_1 tách 2 phương thức thanh toán; khớp tuyệt đối price + freight)
INSERT INTO raw.raw_order_payments (
    order_id, payment_sequential, payment_type, payment_installments, payment_value, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_ord_1',   1, 'voucher',     1,  15.00, TIMESTAMP '2018-01-05 10:05:00', 'r', 0,   1515146700000, 'batch',                       0, 1),
    ('ci_ord_1',   2, 'credit_card', 2, 100.00, TIMESTAMP '2018-01-05 10:05:00', 'r', 0,   1515146700000, 'batch',                       0, 2),
    ('ci_ord_2',   1, 'credit_card', 3, 220.00, TIMESTAMP '2018-01-10 09:05:00', 'r', 0,   1515575100000, 'batch',                       0, 3),
    ('ci_ord_3',   1, 'boleto',      1, 168.00, TIMESTAMP '2018-02-05 10:05:00', 'c', 252, 1517825100000, 'olist.public.order_payments', 0, 1),
    ('ci_ord_4',   1, 'debit_card',  1, 132.00, TIMESTAMP '2018-02-15 10:05:00', 'c', 302, 1518689100000, 'olist.public.order_payments', 0, 2),
    ('ci_ord_5',   1, 'credit_card', 1,  60.00, TIMESTAMP '2018-01-20 10:05:00', 'r', 0,   1516442700000, 'batch',                       0, 4),
    ('ci_ord_del', 1, 'credit_card', 1,  88.00, TIMESTAMP '2018-01-18 10:05:00', 'c', 152, 1516269900000, 'olist.public.order_payments', 0, 3)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;

-- 10. Order reviews (multi-review trên ci_ord_1 + shared review_id trên ci_ord_2 và ci_ord_3)
INSERT INTO raw.raw_order_reviews (
    review_id, order_id, review_score, review_comment_title, review_comment_message,
    review_creation_date, review_answer_timestamp, updated_at,
    _op, _lsn, _ts_ms, _kafka_topic, _kafka_partition, _kafka_offset
) VALUES
    ('ci_rev_1a',     'ci_ord_1', 4, 'Good',    'Fast delivery',   TIMESTAMP '2018-01-11 10:00:00', TIMESTAMP '2018-01-11 12:00:00', TIMESTAMP '2018-01-11 12:00:00', 'r', 0,   1515672000000, 'batch',                      0, 1),
    ('ci_rev_1b',     'ci_ord_1', 5, 'Great',   'Updated review',  TIMESTAMP '2018-01-12 10:00:00', TIMESTAMP '2018-01-12 12:00:00', TIMESTAMP '2018-01-12 12:00:00', 'r', 0,   1515758400000, 'batch',                      0, 2),
    ('ci_rev_shared', 'ci_ord_2', 2, 'Late',    'Arrived late',    TIMESTAMP '2018-01-26 10:00:00', TIMESTAMP '2018-01-26 15:00:00', TIMESTAMP '2018-01-26 15:00:00', 'r', 0,   1516978800000, 'batch',                      0, 3),
    ('ci_rev_shared', 'ci_ord_3', 5, 'Perfect', 'Second purchase', TIMESTAMP '2018-02-12 10:00:00', TIMESTAMP '2018-02-12 15:00:00', TIMESTAMP '2018-02-12 15:00:00', 'c', 253, 1518447600000, 'olist.public.order_reviews', 0, 1)
ON CONFLICT (_kafka_topic, _kafka_partition, _kafka_offset) DO NOTHING;
