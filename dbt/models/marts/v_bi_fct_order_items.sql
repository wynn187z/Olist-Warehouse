{{ config(materialized='view') }}

-- View sạch cho Power BI (đã lọc NOT is_deleted, có sẵn order_status để tính GMV trực tiếp).
SELECT *
FROM {{ ref('fct_order_items') }}
WHERE NOT is_deleted
