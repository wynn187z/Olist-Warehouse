-- SCD Type 2 dựng từ log CDC (thay cho dbt snapshot dùng giờ chạy thật).
-- Với _op = 'd', consumer/simulator ghi updated_at theo thời điểm xóa (sim_now) để đóng valid_to.
WITH dedup_raw AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        LOWER(TRIM(seller_city)) AS seller_city,
        UPPER(TRIM(seller_state)) AS seller_state,
        updated_at::timestamp AS updated_at,
        (_op = 'd') AS is_deleted,
        ROW_NUMBER() OVER (
            PARTITION BY seller_id, updated_at
            ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
        ) AS rn
    FROM {{ source('raw', 'raw_sellers') }}
),
flagged AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        updated_at,
        is_deleted,
        LAG(seller_zip_code_prefix) OVER w AS prev_zip,
        LAG(seller_city)            OVER w AS prev_city,
        LAG(seller_state)           OVER w AS prev_state,
        LAG(is_deleted)             OVER w AS prev_deleted
    FROM dedup_raw
    WHERE rn = 1
    WINDOW w AS (PARTITION BY seller_id ORDER BY updated_at)
),
changed_only AS (
    -- Loại các lần update không đổi thuộc tính SCD2 để không sinh version rác
    SELECT
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        updated_at,
        is_deleted
    FROM flagged
    WHERE prev_deleted IS NULL
       OR seller_zip_code_prefix IS DISTINCT FROM prev_zip
       OR seller_city IS DISTINCT FROM prev_city
       OR seller_state IS DISTINCT FROM prev_state
       OR is_deleted IS DISTINCT FROM prev_deleted
),
timeline AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        updated_at,
        is_deleted,
        LAG(updated_at)  OVER w AS prev_at,
        LEAD(updated_at) OVER w AS next_at
    FROM changed_only
    WINDOW w AS (PARTITION BY seller_id ORDER BY updated_at)
)
SELECT
    md5(seller_id || '|' || updated_at::text) AS seller_sk,
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    CASE WHEN prev_at IS NULL THEN TIMESTAMP '1900-01-01' ELSE updated_at END AS valid_from,
    COALESCE(next_at, TIMESTAMP '9999-12-31') AS valid_to,
    (next_at IS NULL) AS is_current
FROM timeline
WHERE NOT is_deleted
UNION ALL
SELECT
    '-1',
    '-1',
    NULL,
    NULL,
    NULL,
    TIMESTAMP '1900-01-01',
    TIMESTAMP '9999-12-31',
    TRUE
