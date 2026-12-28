-- Chuẩn hóa bảng geolocation về grain zip_code_prefix:
--   - Dùng trung vị (PERCENTILE_CONT(0.5)) cho lat/lng để chống tọa độ ngoại lai ngoài Brazil.
--   - Chuẩn hóa chữ thường & bỏ dấu tiếng Bồ Đào Nha bằng TRANSLATE (không phụ thuộc extension unaccent).
--   - Chọn city/state theo tần suất xuất hiện nhiều nhất (mode), tie-break theo thứ tự chữ cái.
WITH cleaned AS (
    SELECT
        geolocation_zip_code_prefix AS zip_code_prefix,
        geolocation_lat,
        geolocation_lng,
        TRIM(
            REGEXP_REPLACE(
                TRANSLATE(
                    geolocation_city,
                    'áàâãäéèêëíìîïóòôõöúùûüçñ',
                    'aaaaaeeeeiiiiooooouuuucn'
                ),
                '\s+',
                ' ',
                'g'
            )
        ) AS city_normalized,
        geolocation_state AS state_normalized
    FROM {{ ref('stg_geolocation') }}
    WHERE NOT is_deleted
),
coords AS (
    SELECT
        zip_code_prefix,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY geolocation_lat) AS lat,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY geolocation_lng) AS lng
    FROM cleaned
    GROUP BY zip_code_prefix
),
city_counts AS (
    SELECT
        zip_code_prefix,
        city_normalized,
        state_normalized,
        COUNT(*) AS cnt,
        ROW_NUMBER() OVER (
            PARTITION BY zip_code_prefix
            ORDER BY COUNT(*) DESC, city_normalized ASC, state_normalized ASC
        ) AS rn
    FROM cleaned
    GROUP BY zip_code_prefix, city_normalized, state_normalized
)
SELECT
    c.zip_code_prefix,
    c.lat,
    c.lng,
    cc.city_normalized AS city,
    cc.state_normalized AS state
FROM coords c
INNER JOIN city_counts cc
    ON c.zip_code_prefix = cc.zip_code_prefix
WHERE cc.rn = 1
