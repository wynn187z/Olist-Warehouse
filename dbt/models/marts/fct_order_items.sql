-- Grain: 1 dòng sản phẩm trong đơn (order_id, order_item_id).
-- Denormalize order_status từ fct_orders để Power BI tính GMV không cần nối fact-to-fact.
SELECT
    oi.order_id,
    oi.order_item_id,
    o.order_status,
    o.purchase_date,
    COALESCE(s.seller_sk, '-1') AS seller_sk,
    COALESCE(p.product_sk, '-1') AS product_sk,
    oi.shipping_limit_date,
    oi.price,
    oi.freight_value,
    (oi.is_deleted OR o.is_deleted) AS is_deleted
FROM {{ ref('stg_order_items') }} oi
INNER JOIN {{ ref('fct_orders') }} o
    ON oi.order_id = o.order_id
LEFT JOIN {{ ref('dim_seller') }} s
    ON oi.seller_id = s.seller_id
   AND o.order_purchase_timestamp >= s.valid_from
   AND o.order_purchase_timestamp < s.valid_to
LEFT JOIN {{ ref('dim_product') }} p
    ON oi.product_id = p.product_id
   AND o.order_purchase_timestamp >= p.valid_from
   AND o.order_purchase_timestamp < p.valid_to
