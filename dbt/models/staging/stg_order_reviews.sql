WITH ranked AS (
    SELECT
        review_id,
        order_id,
        review_score::int AS review_score,
        review_comment_title,
        review_comment_message,
        review_creation_date::timestamp AS review_creation_date,
        review_answer_timestamp::timestamp AS review_answer_timestamp,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY review_id, order_id
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_order_reviews') }}
)
SELECT
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
