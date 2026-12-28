{{ config(severity='warn') }}

-- Cảnh báo các đơn có thứ tự mốc thời gian giao vận bị đảo ngược (timeline âm).
SELECT
    order_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date
FROM {{ ref('v_bi_fct_orders') }}
WHERE NOT is_timeline_valid
