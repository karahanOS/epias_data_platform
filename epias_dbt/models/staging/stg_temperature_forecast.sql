{{ config(materialized='table') }}

-- The temperature forecast 24 hours before each hour, averaged over the cities.
-- Every fetch covers a week, so an hour is in several partitions: the newest one wins.
WITH newest AS (
  SELECT
    CAST(date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul' AS ts,
    city,
    temperature_2m
  FROM {{ source('silver', 'temperature_forecast') }}
  QUALIFY
    ROW_NUMBER() OVER (PARTITION BY date, city ORDER BY year DESC, month DESC, day DESC) = 1
)
SELECT
  CAST(ts AS DATE) AS date,
  EXTRACT(HOUR FROM ts) AS hour,
  AVG(temperature_2m) AS temperature_forecast_c
FROM newest
GROUP BY
  ts
