-- Bảng geolocation không có khóa tự nhiên duy nhất (~1M dòng).
-- Không chạy ROW_NUMBER ở staging; bước tổng hợp & chọn tọa độ trung vị thực hiện ở int_geo_normalized.
SELECT
    geolocation_zip_code_prefix,
    geolocation_lat::double precision AS geolocation_lat,
    geolocation_lng::double precision AS geolocation_lng,
    LOWER(TRIM(geolocation_city)) AS geolocation_city,
    UPPER(TRIM(geolocation_state)) AS geolocation_state,
    updated_at::timestamp AS updated_at,
    (_op = 'd') AS is_deleted,
    _ingested_at
FROM {{ source('raw', 'raw_geolocation') }}
