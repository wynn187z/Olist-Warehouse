-- Grain: 1 cặp đánh giá - đơn hàng (review_id, order_id).
SELECT
    r.review_id,
    r.order_id,
    o.purchase_date,
    o.order_status,
    r.review_score,
    r.review_comment_title,
    r.review_comment_message,
    r.review_creation_date,
    r.review_answer_timestamp,
    (r.is_deleted OR o.is_deleted) AS is_deleted
FROM {{ ref('stg_order_reviews') }} r
INNER JOIN {{ ref('fct_orders') }} o
    ON r.order_id = o.order_id
