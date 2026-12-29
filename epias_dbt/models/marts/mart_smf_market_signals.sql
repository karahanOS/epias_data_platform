{{ config(materialized='table') }}

-- What the market already shows about each delivery hour 2 hours before it starts.
-- Read by both mart_smf_lag_features (training) and mart_smf_forward_features
-- (forecasting), so an input cannot mean different things in the two.
-- Publication delays, measured on the API 2026-12-29 at 23:02 Turkey time:
--   GİP trades up to 22:01, consumption up to hour 21, SMF up to hour 17.
-- So at T-2h the newest known values are trades made in hour T-4 or earlier,
-- consumption of hour T-4 and SMF of hour T-8. For hours further ahead the ASOF
-- joins return the newest value there is.
WITH targets AS (
  SELECT
    date,
    hour,
    date + TO_HOURS(hour) AS ts
  FROM {{ ref('stg_load_estimation') }}
), gip AS (
  SELECT
    date,
    hour,
    SUM(price_try * quantity_mwh) / SUM(quantity_mwh) AS gip_vwap_try
  FROM {{ ref('stg_idm_transactions') }}
  WHERE
    NOT is_multi_hour_block
    AND trade_date + TO_HOURS(trade_hour) <= date + TO_HOURS(hour) - INTERVAL '4' HOUR
  GROUP BY
    date,
    hour
), smf_gap AS (
  SELECT
    s.date + TO_HOURS(s.hour) AS ts,
    s.smf_try - p.ptf_try AS gap,
    AVG(s.smf_try - p.ptf_try) OVER (
      ORDER BY s.date, s.hour ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS gap_24h
  FROM {{ ref('stg_smf') }} AS s
  JOIN {{ ref('mart_ptf_realized') }} AS p
    ON p.date = s.date AND p.hour = s.hour
  WHERE
    NOT s.smf_try IS NULL AND NOT p.ptf_try IS NULL
), load_surprise AS (
  SELECT
    c.date + TO_HOURS(c.hour) AS ts,
    c.actual_consumption - l.forecasted_load_mwh AS surprise,
    AVG(c.actual_consumption - l.forecasted_load_mwh) OVER (
      ORDER BY c.date, c.hour ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS surprise_24h
  FROM {{ ref('stg_load_vs_actual') }} AS c
  JOIN {{ ref('stg_load_estimation') }} AS l
    ON l.date = c.date AND l.hour = c.hour
  WHERE
    c.actual_consumption > 0
)
SELECT
  t.date,
  t.hour,
  g.gip_vwap_try - p.ptf_try AS gip_ptf_gap,
  sg.gap AS smf_ptf_gap_last,
  sg.gap_24h AS smf_ptf_gap_24h,
  ls.surprise AS load_surprise_last,
  ls.surprise_24h AS load_surprise_24h
FROM targets AS t
LEFT JOIN gip AS g
  ON g.date = t.date AND g.hour = t.hour
LEFT JOIN {{ ref('mart_ptf_realized') }} AS p
  ON p.date = t.date AND p.hour = t.hour
ASOF LEFT JOIN smf_gap AS sg
  ON t.ts - INTERVAL '8' HOUR >= sg.ts
ASOF LEFT JOIN load_surprise AS ls
  ON t.ts - INTERVAL '4' HOUR >= ls.ts
