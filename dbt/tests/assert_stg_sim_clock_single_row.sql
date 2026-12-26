-- Đảm bảo stg_sim_clock luôn có đúng 1 dòng để CROSS JOIN ở v_bi_fct_orders
-- không bao giờ trả về rỗng hoặc nhân dòng dữ liệu.
SELECT COUNT(*) AS row_count
FROM {{ ref('stg_sim_clock') }}
HAVING COUNT(*) <> 1
