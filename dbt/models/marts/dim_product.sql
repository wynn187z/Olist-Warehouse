-- SCD Type 2 dựng từ log CDC (thay cho dbt snapshot dùng giờ chạy thật).
-- Chuẩn hóa 2 tên cột Kaggle (product_*_lenght -> product_*_length) và ghép bản dịch ngành hàng.
WITH dedup_raw AS (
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
        ROW_NUMBER() OVER (
            PARTITION BY product_id, updated_at
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_products') }}
),
flagged AS (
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
        LAG(product_category_name)      OVER w AS prev_category,
        LAG(product_name_length)        OVER w AS prev_name_length,
        LAG(product_description_length) OVER w AS prev_description_length,
        LAG(product_photos_qty)         OVER w AS prev_photos_qty,
        LAG(product_weight_g)           OVER w AS prev_weight_g,
        LAG(product_length_cm)          OVER w AS prev_length_cm,
        LAG(product_height_cm)          OVER w AS prev_height_cm,
        LAG(product_width_cm)           OVER w AS prev_width_cm,
        LAG(is_deleted)                 OVER w AS prev_deleted
    FROM dedup_raw
    WHERE rn = 1
    WINDOW w AS (PARTITION BY product_id ORDER BY updated_at)
),
changed_only AS (
    -- Loại các lần update không đổi thuộc tính SCD2 để không sinh version rác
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
        is_deleted
    FROM flagged
    WHERE prev_deleted IS NULL
       OR product_category_name      IS DISTINCT FROM prev_category
       OR product_name_length        IS DISTINCT FROM prev_name_length
       OR product_description_length IS DISTINCT FROM prev_description_length
       OR product_photos_qty         IS DISTINCT FROM prev_photos_qty
       OR product_weight_g           IS DISTINCT FROM prev_weight_g
       OR product_length_cm          IS DISTINCT FROM prev_length_cm
       OR product_height_cm          IS DISTINCT FROM prev_height_cm
       OR product_width_cm           IS DISTINCT FROM prev_width_cm
       OR is_deleted                 IS DISTINCT FROM prev_deleted
),
timeline AS (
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
        LAG(updated_at)  OVER w AS prev_at,
        LEAD(updated_at) OVER w AS next_at
    FROM changed_only
    WINDOW w AS (PARTITION BY product_id ORDER BY updated_at)
),
translated AS (
    SELECT
        product_category_name,
        product_category_name_english
    FROM {{ ref('stg_product_category_translation') }}
    WHERE NOT is_deleted
)
SELECT
    md5(p.product_id || '|' || p.updated_at::text) AS product_sk,
    p.product_id,
    p.product_category_name,
    COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS product_category_name_english,
    p.product_name_length,
    p.product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    CASE WHEN p.prev_at IS NULL THEN TIMESTAMP '1900-01-01' ELSE p.updated_at END AS valid_from,
    COALESCE(p.next_at, TIMESTAMP '9999-12-31') AS valid_to,
    (p.next_at IS NULL) AS is_current
FROM timeline p
LEFT JOIN translated t
    ON p.product_category_name = t.product_category_name
WHERE NOT p.is_deleted
UNION ALL
SELECT
    '-1',
    '-1',
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    TIMESTAMP '1900-01-01',
    TIMESTAMP '9999-12-31',
    TRUE
