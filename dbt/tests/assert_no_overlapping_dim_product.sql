-- Chặn pipeline nếu dim_product (SCD2) có khoảng [valid_from, valid_to) chồng lấp hoặc không hợp lệ.
SELECT
    a.product_id,
    a.product_sk AS sk_a,
    b.product_sk AS sk_b,
    a.valid_from AS valid_from_a,
    a.valid_to AS valid_to_a
FROM {{ ref('dim_product') }} a
LEFT JOIN {{ ref('dim_product') }} b
    ON a.product_id = b.product_id
   AND a.product_sk <> b.product_sk
   AND a.valid_from < b.valid_to
   AND b.valid_from < a.valid_to
WHERE a.product_id <> '-1'
  AND (a.valid_from >= a.valid_to OR b.product_sk IS NOT NULL)
