{{ config(materialized='table', schema='gold') }}

SELECT
    store_id,
    nom,
    ville
FROM {{ source('silver', 'stores') }}