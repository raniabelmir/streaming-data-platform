{{ config(materialized='table', schema='gold') }}

SELECT
    customer_id,
    nom,
    email,
    ville,
    date_inscription
FROM {{ source('silver', 'customers') }}