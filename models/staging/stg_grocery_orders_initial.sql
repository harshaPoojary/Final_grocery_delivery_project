{{ config(materialized='view') }}

SELECT *
FROM {{ source('silver', 'silver_table') }}