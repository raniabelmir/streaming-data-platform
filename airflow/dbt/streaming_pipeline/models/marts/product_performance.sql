{{ config(materialized='table', schema='gold') }}

SELECT
    p.product_id,
    p.nom         AS product_name,
    p.categorie,
    p.prix        AS unit_price,
    SUM(f.quantite)   AS total_quantity_sold,
    SUM(f.prix_total) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS nb_orders
FROM {{ ref('dim_products') }} p
JOIN {{ ref('fact_sales') }} f ON p.product_id = f.product_id
GROUP BY 1, 2, 3, 4