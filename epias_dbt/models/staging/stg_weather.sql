{{ config(materialized='table') }}

-- Silver weather.date is a UTC TIMESTAMP.  Convert to Turkish local date/hour so
-- hourly weather rows align with all other staging models (stg_pricing, stg_imbalance,
-- stg_generation, etc.) when JOINed on (date, hour).
SELECT
  CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM CAST(date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(city AS TEXT) AS city_name,
  CAST(temperature_2m AS DOUBLE) AS temperature_celsius,
  CAST(wind_speed_10m AS DOUBLE) AS wind_speed_kmh,
  CAST(shortwave_radiation AS DOUBLE) AS shortwave_radiation,
  CAST(relative_humidity_2m AS DOUBLE) AS relative_humidity
FROM {{ source('silver', 'weather') }}
-- A handful of rows come back with a NULL raw `date` (likely a stray GCS
-- marker object swept up by the external table's wildcard match) — filter
-- them out rather than let them through as phantom NULL (date,hour) rows.
WHERE
  NOT date IS NULL
