{{ config(materialized='table', schema='gold') }}

SELECT
    c.customer_id,
    c.nom,
    c.ville,
    COUNT(DISTINCT f.order_id)  AS total_orders,
    SUM(f.prix_total)           AS lifetime_value,
    MIN(f.order_date)           AS first_order,
    MAX(f.order_date)           AS last_order,
    SUM(f.prix_total) / COUNT(DISTINCT f.order_id) AS avg_order_value
FROM {{ ref('dim_customers') }} c
JOIN {{ ref('fact_sales') }} f ON c.customer_id = f.customer_id
GROUP BY 1, 2, 3