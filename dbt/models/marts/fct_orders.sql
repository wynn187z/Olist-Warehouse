{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='order_id',
        post_hook="CREATE UNIQUE INDEX IF NOT EXISTS idx_fct_orders_order_id ON {{ this }} (order_id)"
    )
}}

{% set start_date = var('start_date', none) %}
{% set end_date = var('end_date', none) %}

WITH orders_with_customer AS (
    SELECT
        o.*,
        c.customer_unique_id,
        c.customer_zip_code_prefix AS delivery_zip_code_prefix
    FROM {{ ref('stg_orders') }} o
    LEFT JOIN {{ ref('stg_customers') }} c
        ON o.customer_id = c.customer_id
    {% if is_incremental() %}
        {% if start_date and end_date %}
        -- Chế độ backfill theo khoảng ngày từ Airflow DAG params
        WHERE o.order_purchase_timestamp::date BETWEEN '{{ start_date }}'::date AND '{{ end_date }}'::date
        {% else %}
        -- Chế độ incremental thường: lọc theo watermark _ingested_at kèm lookback 10 phút
        -- Mở rộng điều kiện cho customer đến sau để tránh race condition giữa 2 topic Kafka
        WHERE o._ingested_at >= (SELECT COALESCE(MAX(_ingested_at), '1900-01-01'::timestamp) - INTERVAL '10 minutes' FROM {{ this }})
           OR c._ingested_at >= (SELECT COALESCE(MAX(_ingested_at), '1900-01-01'::timestamp) - INTERVAL '10 minutes' FROM {{ this }})
           OR o.order_id IN (SELECT order_id FROM {{ this }} WHERE customer_unique_id IS NULL)
        {% endif %}
    {% endif %}
),
durations AS (
    SELECT
        *,
        EXTRACT(EPOCH FROM order_approved_at - order_purchase_timestamp) / 86400.0 AS raw_approve_days,
        EXTRACT(EPOCH FROM order_delivered_carrier_date - order_approved_at) / 86400.0 AS raw_handling_days,
        EXTRACT(EPOCH FROM order_delivered_customer_date - order_delivered_carrier_date) / 86400.0 AS raw_shipping_days
    FROM orders_with_customer
)
SELECT
    order_id,
    customer_unique_id,
    delivery_zip_code_prefix,
    order_status,
    order_purchase_timestamp,
    order_purchase_timestamp::date AS purchase_date,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    is_deleted,
    _ingested_at,
    CASE
        WHEN order_delivered_customer_date IS NULL THEN NULL
        ELSE order_delivered_customer_date::date > order_estimated_delivery_date::date
    END AS is_late,
    -- Cờ kiểm tra thứ tự mốc thời gian hợp lệ
    (
        COALESCE(raw_approve_days >= 0, TRUE)
        AND COALESCE(raw_handling_days >= 0, TRUE)
        AND COALESCE(raw_shipping_days >= 0, TRUE)
    ) AS is_timeline_valid,
    -- Gán NULL cho khoảng thời gian âm để không làm lệch Median/P90 trên BI
    CASE WHEN raw_approve_days >= 0 THEN raw_approve_days END AS approve_days,
    CASE WHEN raw_handling_days >= 0 THEN raw_handling_days END AS handling_days,
    CASE WHEN raw_shipping_days >= 0 THEN raw_shipping_days END AS shipping_days
FROM durations
