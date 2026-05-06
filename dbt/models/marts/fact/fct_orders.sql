{{ config(
    materialized='incremental',
    unique_key='order_id',
    indexes=[
        {'columns': ['order_purchase_timestamp']},
        {'columns': ['customer_id']}
    ]
) }}

SELECT
    o.order_id,
    o.customer_id,
    o.order_purchase_timestamp,
    SUM(oi.price) AS total_amount
FROM {{ ref('stg_orders') }} o
JOIN {{ ref('stg_order_items') }} oi
    ON o.order_id = oi.order_id

{% if is_incremental() %}
WHERE o.order_purchase_timestamp >= (
    SELECT MAX(order_purchase_timestamp) - INTERVAL '3 days'
    FROM {{ this }}
)
{% endif %}

GROUP BY 1,2,3