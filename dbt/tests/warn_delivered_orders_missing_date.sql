{{ config(severity='warn') }}

-- Cảnh báo các đơn có trạng thái 'delivered' nhưng thiếu ngày giao hàng cho khách.
SELECT
    order_id,
    order_purchase_timestamp,
    order_delivered_carrier_date,
    order_estimated_delivery_date
FROM {{ ref('v_bi_fct_orders') }}
WHERE order_status = 'delivered'
  AND order_delivered_customer_date IS NULL
