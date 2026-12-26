WITH ranked AS (
    SELECT
        order_id,
        order_item_id::int AS order_item_id,
        product_id,
        seller_id,
        shipping_limit_date::timestamp AS shipping_limit_date,
        price::numeric(12, 2) AS price,
        freight_value::numeric(12, 2) AS freight_value,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY order_id, order_item_id
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_order_items') }}
)
SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price,
    freight_value,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
