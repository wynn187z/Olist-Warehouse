-- Dùng DISTINCT ON để PostgreSQL planner ước lượng đúng cardinality (tránh Nested Loop khi join/backfill).
SELECT DISTINCT ON (customer_id)
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    LOWER(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state,
    updated_at::timestamp AS updated_at,
    (_op = 'd') AS is_deleted,
    _ingested_at
FROM {{ source('raw', 'raw_customers') }}
ORDER BY customer_id, _lsn DESC NULLS LAST, _ts_ms DESC NULLS LAST, _kafka_offset DESC NULLS LAST
