-- Grain: 1 khách hàng duy nhất (customer_unique_id).
-- Giữ địa chỉ mới nhất theo đơn hàng gần nhất; địa chỉ giao của từng đơn lưu trên fct_orders.
WITH customer_orders AS (
    SELECT
        c.customer_id,
        c.customer_unique_id,
        c.customer_zip_code_prefix,
        c.customer_city,
        c.customer_state,
        c.updated_at,
        o.order_purchase_timestamp
    FROM {{ ref('stg_customers') }} c
    LEFT JOIN {{ ref('stg_orders') }} o
        ON c.customer_id = o.customer_id
       AND NOT o.is_deleted
    WHERE NOT c.is_deleted
),
ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_unique_id
            ORDER BY order_purchase_timestamp DESC NULLS LAST, updated_at DESC, customer_id DESC
        ) AS rn
    FROM customer_orders
),
agg AS (
    SELECT
        customer_unique_id,
        MIN(order_purchase_timestamp) AS first_order_at,
        MAX(order_purchase_timestamp) AS last_order_at,
        COUNT(DISTINCT CASE WHEN order_purchase_timestamp IS NOT NULL THEN customer_id END)::int AS total_orders
    FROM customer_orders
    GROUP BY customer_unique_id
)
SELECT
    r.customer_unique_id,
    r.customer_zip_code_prefix,
    r.customer_city,
    r.customer_state,
    a.first_order_at,
    a.last_order_at,
    a.total_orders
FROM ranked r
INNER JOIN agg a
    ON r.customer_unique_id = a.customer_unique_id
WHERE r.rn = 1
