{{ config(materialized='table') }}

-- stg_outages_daily: Arıza/bakım span olaylarını GENERATE_DATE_ARRAY ile
-- günlük satırlara genişletir. Her (id, active_date) çifti benzersizdir.
-- Bu model mart_supply_shock_index ve mart_capacity_utilization için temel veriyi sağlar.
WITH spans AS (
  SELECT
    id,
    company_name,
    plant_name,
    installed_capacity_mwh,
    outage_capacity_mwh,
    outage_reason,
    date AS start_date,
    CAST(end_time AS DATE) AS end_date
  FROM {{ ref('stg_outages') }}
  WHERE
    NOT date IS NULL
), daily_expanded AS (
  SELECT
    s.id,
    s.company_name,
    s.plant_name,
    s.installed_capacity_mwh,
    s.outage_capacity_mwh,
    s.outage_reason,
    s.start_date,
    s.end_date,
    active_date
  FROM spans AS s
  CROSS JOIN UNNEST(CAST(GENERATE_SERIES(
    s.start_date,
    CASE
      WHEN s.end_date IS NULL OR CURRENT_DATE IS NULL
      THEN NULL
      ELSE LEAST(s.end_date, CURRENT_DATE)
    -- Guard: cap at today to avoid unbounded future rows
    END,
    INTERVAL '1' DAY
  ) AS DATE[])) AS _t0(active_date)
  WHERE
    -- skip malformed spans
    s.end_date >= s.start_date
)
SELECT
  *
FROM daily_expanded
