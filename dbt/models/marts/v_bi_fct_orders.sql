{{ config(materialized='view') }}

-- View sạch cho Power BI: lọc NOT is_deleted, tính is_overdue theo stg_sim_clock (1 dòng duy nhất),
-- và ghép 1:1 với các bảng tổng hợp thanh toán/đánh giá để tránh nhân dòng.
SELECT
    o.*,
    COALESCE(
        o.order_delivered_customer_date IS NULL
        AND o.order_status NOT IN ('delivered', 'canceled', 'unavailable')
        AND c.sim_now::date > o.order_estimated_delivery_date::date,
        FALSE
    ) AS is_overdue,
    pay.total_payment_value,
    COALESCE(pay.payment_count, 0) AS payment_count,
    rev.latest_review_score,
    rev.avg_review_score,
    COALESCE(rev.review_count, 0) AS review_count
FROM {{ ref('fct_orders') }} o
CROSS JOIN {{ ref('stg_sim_clock') }} c
LEFT JOIN {{ ref('int_order_payments_agg') }} pay
    ON o.order_id = pay.order_id
LEFT JOIN {{ ref('int_order_reviews_dedup') }} rev
    ON o.order_id = rev.order_id
WHERE NOT o.is_deleted
