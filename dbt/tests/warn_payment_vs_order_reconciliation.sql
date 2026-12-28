{{ config(severity='warn') }}

-- Cảnh báo các đơn có chênh lệch giữa tổng thanh toán và tổng tiền hàng + phí vận chuyển (> 1.00).
WITH item_totals AS (
    SELECT
        order_id,
        SUM(price + freight_value) AS expected_total
    FROM {{ ref('v_bi_fct_order_items') }}
    GROUP BY order_id
)
SELECT
    i.order_id,
    i.expected_total,
    p.total_payment_value,
    (p.total_payment_value - i.expected_total) AS diff
FROM item_totals i
INNER JOIN {{ ref('int_order_payments_agg') }} p
    ON i.order_id = p.order_id
WHERE ABS(p.total_payment_value - i.expected_total) > 1.00
