-- Grain: 1 lần thanh toán của đơn (order_id, payment_sequential).
SELECT
    p.order_id,
    p.payment_sequential,
    o.purchase_date,
    o.order_status,
    p.payment_type,
    p.payment_installments,
    p.payment_value,
    (p.is_deleted OR o.is_deleted) AS is_deleted
FROM {{ ref('stg_order_payments') }} p
INNER JOIN {{ ref('fct_orders') }} o
    ON p.order_id = o.order_id
