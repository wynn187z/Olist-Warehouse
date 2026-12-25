-- Khởi tạo schema OLTP nguồn cho bộ dữ liệu Olist (PostgreSQL 15+)
-- LƯU Ý: Tên cột và kiểu dữ liệu dựa trên cấu trúc công bố của Olist trên Kaggle.
-- Cần đối chiếu và điều chỉnh lại sau khi chạy profile trên bộ dữ liệu CSV thực tế.

-- Đồng hồ mô phỏng (chỉ 1 dòng duy nhất)
CREATE TABLE IF NOT EXISTS public.sim_clock (
    id INT PRIMARY KEY CHECK (id = 1),
    sim_now TIMESTAMP NOT NULL
);

INSERT INTO public.sim_clock (id, sim_now)
VALUES (1, TIMESTAMP '2016-09-01 00:00:00')
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS public.customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64) NOT NULL,
    customer_zip_code_prefix VARCHAR(10),
    customer_city VARCHAR(100),
    customer_state VARCHAR(10),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

CREATE TABLE IF NOT EXISTS public.sellers (
    seller_id VARCHAR(64) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(100),
    seller_state VARCHAR(10),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

CREATE TABLE IF NOT EXISTS public.products (
    product_id VARCHAR(64) PRIMARY KEY,
    product_category_name VARCHAR(100),
    -- Giữ nguyên tên cột sai chính tả theo header CSV Kaggle; chuẩn hóa lại thành *_length ở tầng staging
    product_name_lenght INT,
    product_description_lenght INT,
    product_photos_qty INT,
    product_weight_g NUMERIC(12, 2),
    product_length_cm NUMERIC(12, 2),
    product_height_cm NUMERIC(12, 2),
    product_width_cm NUMERIC(12, 2),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

CREATE TABLE IF NOT EXISTS public.product_category_name_translation (
    product_category_name VARCHAR(100) PRIMARY KEY,
    product_category_name_english VARCHAR(100),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

CREATE TABLE IF NOT EXISTS public.orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL,
    order_status VARCHAR(32) NOT NULL,
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

CREATE TABLE IF NOT EXISTS public.order_items (
    order_id VARCHAR(64) NOT NULL,
    order_item_id INT NOT NULL,
    product_id VARCHAR(64) NOT NULL,
    seller_id VARCHAR(64) NOT NULL,
    shipping_limit_date TIMESTAMP,
    price NUMERIC(12, 2),
    freight_value NUMERIC(12, 2),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00',
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS public.order_payments (
    order_id VARCHAR(64) NOT NULL,
    payment_sequential INT NOT NULL,
    payment_type VARCHAR(32),
    payment_installments INT,
    payment_value NUMERIC(12, 2),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00',
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE IF NOT EXISTS public.order_reviews (
    review_id VARCHAR(64) NOT NULL,
    order_id VARCHAR(64) NOT NULL,
    review_score INT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00',
    PRIMARY KEY (review_id, order_id)
);

CREATE TABLE IF NOT EXISTS public.geolocation (
    geolocation_zip_code_prefix VARCHAR(10),
    geolocation_lat DOUBLE PRECISION,
    geolocation_lng DOUBLE PRECISION,
    geolocation_city VARCHAR(100),
    geolocation_state VARCHAR(10),
    updated_at TIMESTAMP NOT NULL DEFAULT TIMESTAMP '2016-09-01 00:00:00'
);

-- Đặt REPLICA IDENTITY FULL để Debezium lấy đủ trường `before` khi xảy ra DELETE
ALTER TABLE public.sim_clock REPLICA IDENTITY FULL;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
ALTER TABLE public.order_items REPLICA IDENTITY FULL;
ALTER TABLE public.order_payments REPLICA IDENTITY FULL;
ALTER TABLE public.order_reviews REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;
ALTER TABLE public.sellers REPLICA IDENTITY FULL;
ALTER TABLE public.products REPLICA IDENTITY FULL;
ALTER TABLE public.product_category_name_translation REPLICA IDENTITY FULL;
ALTER TABLE public.geolocation REPLICA IDENTITY FULL;
