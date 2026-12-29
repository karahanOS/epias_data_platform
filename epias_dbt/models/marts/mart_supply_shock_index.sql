{{ config(materialized='table') }}

-- Daily energy lost to outages as a share of available capacity (both in MWh).
WITH daily_outages AS (
  SELECT
    date,
    SUM(outage_mw) AS total_outage_mwh
  FROM {{ ref('stg_outages_hourly') }}
  WHERE
    date <= CAST(CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Istanbul' AS DATE)
  GROUP BY
    1
), daily_aic AS (
  SELECT
    date,
    SUM(total_aic_mwh) AS total_available_capacity_mwh
  FROM {{ ref('stg_aic') }}
  GROUP BY
    1
)
SELECT
  o.date,
  o.total_outage_mwh,
  a.total_available_capacity_mwh,
  o.total_outage_mwh / NULLIF(a.total_available_capacity_mwh, 0) AS supply_shock_index
FROM daily_outages AS o
LEFT JOIN daily_aic AS a
  ON o.date = a.date
