{{ config(materialized='table') }}

WITH gen AS (
  SELECT
    *
  FROM {{ ref('stg_generation') }}
), forecast AS (
  SELECT
    *
  FROM {{ ref('stg_res_forecast') }}
)
SELECT
  g.date,
  g.hour,
  g.wind_generation_mwh,
  g.solar_generation_mwh,
  f.forecasted_res_mwh,
  (
    g.wind_generation_mwh - f.forecasted_res_mwh
  ) AS wind_forecast_error
FROM gen AS g
LEFT JOIN forecast AS f
  ON g.date = f.date AND g.hour = f.hour
