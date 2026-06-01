{{ config(materialized='incremental', schema='gold', unique_key='item_id') }}

SELECT
    oi.item_id,
    oi.order_id,
    o.customer_id,
    o.store_id,
    oi.product_id,
    o.order_date,
    oi.quantite,
    oi.prix_total
FROM {{ source('silver', 'order_items') }} oi
JOIN {{ source('silver', 'orders') }} o ON oi.order_id = o.order_id
{% if is_incremental() %}
WHERE o.order_date > (SELECT MAX(order_date) FROM {{ this }})
{% endif %}