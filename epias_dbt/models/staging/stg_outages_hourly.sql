{{ config(materialized='table') }}

-- Capacity lost to outages per delivery hour (Turkey time), weighted by the share
-- of the hour the outage covered.
-- known_outage_mw is the forecast input: only outages already under way 5 hours
-- before the hour, the same information cut-off as smf_try_lag_5h. Training and
-- forecasting both read this column, so it cannot mean different things in each.
-- shortcut: caseEndDate is the latest revision, not the end time known back then; EPİAŞ does not publish the revision history.
WITH active_hours AS (
  SELECT
    outage_capacity_mwh,
    start_time,
    end_time,
    hour_start
  FROM {{ ref('stg_outages') }}
  CROSS JOIN UNNEST(GENERATE_SERIES(
    DATE_TRUNC('hour', start_time),
    LEAST(end_time, CURRENT_TIMESTAMP + INTERVAL '2' DAY),
    INTERVAL '1' HOUR
  )) AS _t0(hour_start)
  WHERE
    end_time > start_time AND outage_capacity_mwh > 0 AND hour_start < end_time
), weighted AS (
  SELECT
    hour_start AT TIME ZONE 'Asia/Istanbul' AS local_hour,
    outage_capacity_mwh * DATE_DIFF(
      'second',
      GREATEST(start_time, hour_start),
      LEAST(end_time, hour_start + INTERVAL '1' HOUR)
    ) / 3600.0 AS lost_mw,
    start_time <= hour_start - INTERVAL '5' HOUR AS is_known
  FROM active_hours
)
SELECT
  CAST(local_hour AS DATE) AS date,
  CAST(EXTRACT(HOUR FROM local_hour) AS BIGINT) AS hour,
  SUM(lost_mw) AS outage_mw,
  COALESCE(SUM(lost_mw) FILTER (WHERE is_known), 0) AS known_outage_mw
FROM weighted
GROUP BY
  1,
  2
