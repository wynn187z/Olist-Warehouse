-- Tổng hợp thanh toán về grain order_id để đối soát với price + freight_value
-- và tránh fan-out join với order_items.
SELECT
    order_id,
    SUM(payment_value)::numeric(14, 2) AS total_payment_value,
    COUNT(*)::int AS payment_count,
    COUNT(DISTINCT payment_type)::int AS payment_type_count,
    MAX(payment_installments)::int AS max_installments,
    STRING_AGG(DISTINCT payment_type, ', ' ORDER BY payment_type) AS payment_types
FROM {{ ref('stg_order_payments') }}
WHERE NOT is_deleted
GROUP BY order_id
