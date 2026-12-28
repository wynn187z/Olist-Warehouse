SELECT
    zip_code_prefix,
    lat,
    lng,
    city,
    state
FROM {{ ref('int_geo_normalized') }}
