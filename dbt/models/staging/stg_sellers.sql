WITH ranked AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        LOWER(TRIM(seller_city)) AS seller_city,
        UPPER(TRIM(seller_state)) AS seller_state,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY seller_id
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_sellers') }}
)
SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
