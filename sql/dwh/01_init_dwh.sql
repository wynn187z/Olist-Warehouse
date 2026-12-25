-- Khởi tạo schema & tầng raw cho PostgreSQL DWH (PostgreSQL 15+)
-- Mọi bảng raw đều append-only kèm metadata CDC và khóa duy nhất chặn đọc trùng offset.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;

CREATE TABLE IF NOT EXISTS raw.sim_clock (
    id INT,
    sim_now TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_orders (
    order_id VARCHAR(64),
    customer_id VARCHAR(64),
    order_status VARCHAR(32),
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_order_items (
    order_id VARCHAR(64),
    order_item_id INT,
    product_id VARCHAR(64),
    seller_id VARCHAR(64),
    shipping_limit_date TIMESTAMP,
    price NUMERIC(12, 2),
    freight_value NUMERIC(12, 2),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_order_payments (
    order_id VARCHAR(64),
    payment_sequential INT,
    payment_type VARCHAR(32),
    payment_installments INT,
    payment_value NUMERIC(12, 2),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_order_reviews (
    review_id VARCHAR(64),
    order_id VARCHAR(64),
    review_score INT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_customers (
    customer_id VARCHAR(64),
    customer_unique_id VARCHAR(64),
    customer_zip_code_prefix VARCHAR(10),
    customer_city VARCHAR(100),
    customer_state VARCHAR(10),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_sellers (
    seller_id VARCHAR(64),
    seller_zip_code_prefix VARCHAR(10),
    seller_city VARCHAR(100),
    seller_state VARCHAR(10),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_products (
    product_id VARCHAR(64),
    product_category_name VARCHAR(100),
    -- Giữ nguyên tên cột sai chính tả theo header CSV Kaggle; chuẩn hóa lại thành *_length ở tầng staging
    product_name_lenght INT,
    product_description_lenght INT,
    product_photos_qty INT,
    product_weight_g NUMERIC(12, 2),
    product_length_cm NUMERIC(12, 2),
    product_height_cm NUMERIC(12, 2),
    product_width_cm NUMERIC(12, 2),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_geolocation (
    geolocation_zip_code_prefix VARCHAR(10),
    geolocation_lat DOUBLE PRECISION,
    geolocation_lng DOUBLE PRECISION,
    geolocation_city VARCHAR(100),
    geolocation_state VARCHAR(10),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);

CREATE TABLE IF NOT EXISTS raw.raw_product_category_name_translation (
    product_category_name VARCHAR(100),
    product_category_name_english VARCHAR(100),
    updated_at TIMESTAMP,
    _ingested_at TIMESTAMP NOT NULL DEFAULT NOW(),
    _op TEXT NOT NULL,
    _lsn BIGINT NOT NULL,
    _ts_ms BIGINT NOT NULL,
    _kafka_topic TEXT NOT NULL,
    _kafka_partition INT NOT NULL,
    _kafka_offset BIGINT NOT NULL,
    UNIQUE (_kafka_topic, _kafka_partition, _kafka_offset)
);
