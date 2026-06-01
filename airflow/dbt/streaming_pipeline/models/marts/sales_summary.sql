{{ config(materialized='table', schema='gold') }}

SELECT
    s.nom          AS store_name,
    s.ville        AS store_city,
    DATE_TRUNC('month', f.order_date) AS month,
    COUNT(DISTINCT f.order_id)        AS total_orders,
    SUM(f.prix_total)                AS total_revenue
FROM {{ ref('fact_sales') }} f
JOIN {{ ref('dim_stores') }} s ON f.store_id = s.store_id
GROUP BY 1, 2, 3