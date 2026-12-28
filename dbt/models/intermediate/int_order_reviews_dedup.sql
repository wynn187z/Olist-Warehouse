-- Gom quan hệ N:N giữa review_id và order_id về đúng grain order_id
-- bằng window functions một lượt (tránh self-join bị Nested Loop trong PostgreSQL).
WITH enriched AS (
    SELECT
        order_id,
        review_id,
        review_score,
        review_creation_date,
        review_answer_timestamp,
        COUNT(*) OVER (PARTITION BY order_id)::int AS review_count,
        ROUND(AVG(review_score) OVER (PARTITION BY order_id)::numeric, 2) AS avg_review_score,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY review_creation_date DESC NULLS LAST, review_answer_timestamp DESC NULLS LAST, review_id DESC
        ) AS rn
    FROM {{ ref('stg_order_reviews') }}
    WHERE NOT is_deleted
)
SELECT
    order_id,
    review_id AS latest_review_id,
    review_score AS latest_review_score,
    avg_review_score,
    review_count,
    review_creation_date AS latest_review_creation_date,
    review_answer_timestamp AS latest_review_answer_timestamp
FROM enriched
WHERE rn = 1
