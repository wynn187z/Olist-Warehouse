-- Chặn pipeline nếu tổng price hoặc số dòng ở v_bi_fct_order_items
-- lệch so với stg_order_items (loại trừ cả item bị xóa lẫn item thuộc đơn bị xóa).
WITH staging_totals AS (
    SELECT
        COUNT(*) AS stg_rows,
        COALESCE(SUM(oi.price), 0) AS stg_price
    FROM {{ ref('stg_order_items') }} oi
    INNER JOIN {{ ref('stg_orders') }} o
        ON oi.order_id = o.order_id
    WHERE NOT (oi.is_deleted OR o.is_deleted)
),
mart_totals AS (
    SELECT
        COUNT(*) AS mart_rows,
        COALESCE(SUM(price), 0) AS mart_price
    FROM {{ ref('v_bi_fct_order_items') }}
)
SELECT
    s.stg_rows,
    m.mart_rows,
    s.stg_price,
    m.mart_price,
    (m.mart_price - s.stg_price) AS price_diff
FROM staging_totals s
CROSS JOIN mart_totals m
WHERE s.stg_rows <> m.mart_rows
   OR ABS(m.mart_price - s.stg_price) > 0.01
