-- Debezium/Consumer đã chuẩn hóa timestamp về ISO-8601/TIMESTAMP trước khi ghi raw.
-- Giữ is_deleted thay vì lọc _op <> 'd' để incremental delete+insert ở tầng mart xử lý xóa sạch.
-- Dùng DISTINCT ON để PostgreSQL planner ước lượng đúng cardinality (tránh Nested Loop khi join/backfill).
SELECT DISTINCT ON (order_id)
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp::timestamp AS order_purchase_timestamp,
    order_approved_at::timestamp AS order_approved_at,
    order_delivered_carrier_date::timestamp AS order_delivered_carrier_date,
    order_delivered_customer_date::timestamp AS order_delivered_customer_date,
    order_estimated_delivery_date::timestamp AS order_estimated_delivery_date,
    updated_at::timestamp AS updated_at,
    (_op = 'd') AS is_deleted,
    _ingested_at
FROM {{ source('raw', 'raw_orders') }}
ORDER BY order_id, _lsn DESC NULLS LAST, _ts_ms DESC NULLS LAST, _kafka_offset DESC NULLS LAST
