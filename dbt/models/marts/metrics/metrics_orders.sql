SELECT
    DATE(order_purchase_timestamp) as date,
    COUNT(*) as total_orders,
    SUM(total_amount) as revenue
FROM {{ ref('fct_orders') }}
GROUP BY 1