WITH ranked AS (
    SELECT
        product_category_name,
        product_category_name_english,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY product_category_name
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_product_category_name_translation') }}
)
SELECT
    product_category_name,
    product_category_name_english,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
