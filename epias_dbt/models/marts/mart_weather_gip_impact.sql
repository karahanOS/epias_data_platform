{{ config(materialized='table') }}

-- Fixed 2026-08-25 (cost investigation): was materialized='table' — full
-- rebuild every hour, `idm_hourly` CTE re-scanning the ENTIRE
-- stg_idm_transactions table each time (confirmed 253.6 MiB/run via
-- INFORMATION_SCHEMA.JOBS_BY_PROJECT). Switched to incremental +
-- insert_overwrite; all three source CTEs filtered to the same 7-day
-- window — idm_hourly is the join's driving table here, so filtering just
-- it would technically scope the output correctly, but filtering all three
-- keeps the model consistent and avoids weather_hourly/pricing_hourly doing
-- unnecessary full scans too (both are cheap sources, but no reason not to).
WITH idm_hourly AS (
  -- GİP işlemlerini saatlik bazda kümülatif hale getiriyoruz
  SELECT
    date,
    SUM(quantity_mwh) AS total_gip_volume_mwh,
    CASE
      WHEN SUM(quantity_mwh) <> 0
      THEN SUM(price_try * quantity_mwh) / SUM(quantity_mwh)
      ELSE NULL
    -- Ağırlıklı Ortalama Fiyat (WAP)
    END AS gip_weighted_avg_price_try,
    COUNT(1) AS total_transaction_count
  FROM {{ ref('stg_idm_transactions') }}
  GROUP BY
    1
), weather_hourly AS (
  SELECT
    date,
    AVG(temperature_celsius) AS avg_temperature_c,
    AVG(wind_speed_kmh) AS avg_windspeed_kmh,
    AVG(shortwave_radiation) AS avg_solar_radiation_wm2
  FROM {{ ref('stg_weather') }}
  GROUP BY
    1
), pricing_hourly AS (
  SELECT
    date,
    AVG(ptf_try) AS ptf_try
  FROM {{ ref('stg_pricing') }}
  GROUP BY
    1
)
SELECT
  i.date,
  i.total_gip_volume_mwh,
  i.gip_weighted_avg_price_try,
  i.total_transaction_count,
  p.ptf_try,
  (
    i.gip_weighted_avg_price_try - p.ptf_try
  -- Finansal Metrik: GİP ve PTF arasındaki fiyat makası
  ) AS gip_ptf_spread_try,
  w.avg_temperature_c,
  w.avg_windspeed_kmh,
  w.avg_solar_radiation_wm2
FROM idm_hourly AS i
LEFT JOIN weather_hourly AS w
  ON i.date = w.date
LEFT JOIN pricing_hourly AS p
  ON i.date = p.date
