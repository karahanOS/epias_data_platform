{{ config(materialized='table') }}

-- date/hour are converted to Istanbul local time (UTC+3) to match stg_pricing,
-- which also uses Istanbul local time so that JOINs on (date, hour) align correctly.
-- The raw Silver `date` column is a UTC TIMESTAMP written by parse_epias_timestamp().
SELECT
  CAST(CAST(s.date AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM s.date AT TIME ZONE 'Asia/Istanbul') AS hour,
  CASE CAST(systemDirection AS TEXT)
    WHEN 'Enerji Açığı'
    THEN 'ENERGY_DEFICIT'
    WHEN 'Enerji Fazlası'
    THEN 'ENERGY_SURPLUS'
    WHEN 'Dengede'
    THEN 'IN_BALANCE'
    ELSE CAST(systemDirection AS TEXT)
  -- The EPIAS BPM API returns Turkish labels; normalize to English so downstream
  -- marts can use consistent constants (ENERGY_DEFICIT / ENERGY_SURPLUS / IN_BALANCE).
  -- English values may appear if the computed imbalance path wrote to the same table.
  END AS system_direction
FROM {{ source('silver', 'system_direction') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(s.date AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM s.date AT TIME ZONE 'Asia/Istanbul')
    ORDER BY s.date DESC
  ) = 1
