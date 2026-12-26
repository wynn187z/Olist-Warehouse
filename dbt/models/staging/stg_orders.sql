-- Debezium/Consumer đã chuẩn hóa timestamp về ISO-8601/TIMESTAMP trước khi ghi raw.
-- Giữ is_deleted thay vì lọc _op <> 'd' để incremental delete+insert ở tầng mart xử lý xóa sạch.
WITH ranked AS (
    SELECT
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
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_orders') }}
)
SELECT
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
