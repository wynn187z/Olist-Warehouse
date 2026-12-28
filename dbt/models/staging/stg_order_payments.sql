WITH ranked AS (
    SELECT
        order_id,
        payment_sequential::int AS payment_sequential,
        payment_type,
        payment_installments::int AS payment_installments,
        payment_value::numeric(12, 2) AS payment_value,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY order_id, payment_sequential
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_order_payments') }}
)
SELECT
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
