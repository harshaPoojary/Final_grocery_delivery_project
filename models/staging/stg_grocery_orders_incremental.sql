{{ config(materialized='view') }}

SELECT *
FROM {{ source('silver', 'cleaned_incremental') }}