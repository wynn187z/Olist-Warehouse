-- Chuẩn hóa 2 tên cột sai chính tả từ nguồn Kaggle:
--   product_name_lenght        -> product_name_length
--   product_description_lenght -> product_description_length
WITH ranked AS (
    SELECT
        product_id,
        product_category_name,
        product_name_lenght::int AS product_name_length,
        product_description_lenght::int AS product_description_length,
        product_photos_qty::int AS product_photos_qty,
        product_weight_g::numeric(12, 2) AS product_weight_g,
        product_length_cm::numeric(12, 2) AS product_length_cm,
        product_height_cm::numeric(12, 2) AS product_height_cm,
        product_width_cm::numeric(12, 2) AS product_width_cm,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_products') }}
)
SELECT
    product_id,
    product_category_name,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    updated_at,
    is_deleted,
    _ingested_at
FROM ranked
WHERE rn = 1
