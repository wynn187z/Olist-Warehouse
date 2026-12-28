-- Chặn pipeline nếu dim_seller (SCD2) có khoảng [valid_from, valid_to) chồng lấp hoặc không hợp lệ.
SELECT
    a.seller_id,
    a.seller_sk AS sk_a,
    b.seller_sk AS sk_b,
    a.valid_from AS valid_from_a,
    a.valid_to AS valid_to_a
FROM {{ ref('dim_seller') }} a
LEFT JOIN {{ ref('dim_seller') }} b
    ON a.seller_id = b.seller_id
   AND a.seller_sk <> b.seller_sk
   AND a.valid_from < b.valid_to
   AND b.valid_from < a.valid_to
WHERE a.seller_id <> '-1'
  AND (a.valid_from >= a.valid_to OR b.seller_sk IS NOT NULL)
