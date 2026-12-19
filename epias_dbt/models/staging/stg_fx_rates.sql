{{ config(materialized='table') }}

SELECT
  CAST(date AS DATE) AS date,
  CAST(usdtry AS DOUBLE) AS usdtry,
  CAST(eurtry AS DOUBLE) AS eurtry,
  CAST(is_ffilled AS BOOLEAN) AS is_ffilled
FROM {{ source('silver', 'fx_rates') }}
