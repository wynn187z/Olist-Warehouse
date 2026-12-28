-- Tránh COALESCE(..., '-1') làm pass giả test relationships khi point-in-time join SCD2 bị lỗi.
SELECT
    order_id,
    order_item_id,
    seller_sk,
    product_sk
FROM {{ ref('v_bi_fct_order_items') }}
WHERE seller_sk = '-1'
   OR product_sk = '-1'
