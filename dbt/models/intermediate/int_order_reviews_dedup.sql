-- Gom quan hệ N:N giữa review_id và order_id về đúng grain order_id
-- để gắn điểm đánh giá đại diện vào đơn hàng mà không gây nhân dòng.
WITH filtered AS (
    SELECT
        review_id,
        order_id,
        review_score,
        review_creation_date,
        review_answer_timestamp
    FROM {{ ref('stg_order_reviews') }}
    WHERE NOT is_deleted
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY review_creation_date DESC NULLS LAST, review_answer_timestamp DESC NULLS LAST, review_id DESC
        ) AS rn
    FROM filtered
),
agg AS (
    SELECT
        order_id,
        COUNT(*)::int AS review_count,
        ROUND(AVG(review_score)::numeric, 2) AS avg_review_score
    FROM filtered
    GROUP BY order_id
)
SELECT
    r.order_id,
    r.review_id AS latest_review_id,
    r.review_score AS latest_review_score,
    a.avg_review_score,
    a.review_count,
    r.review_creation_date AS latest_review_creation_date,
    r.review_answer_timestamp AS latest_review_answer_timestamp
FROM ranked r
INNER JOIN agg a
    ON r.order_id = a.order_id
WHERE r.rn = 1
