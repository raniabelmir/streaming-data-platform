{{ config(materialized='table', schema='gold') }}

SELECT
    product_id,
    nom,
    categorie,
    prix
FROM {{ source('silver', 'products') }}