{{ config(materialized='table') }}

-- What the market already shows about each delivery hour 2 hours before it starts.
-- Read by both mart_smf_lag_features (training) and mart_smf_forward_features
-- (forecasting), so an input cannot mean different things in the two.
-- Publication delays, measured on the API 2026-12-29/30, Turkey time: SMF of hour H
-- by H+6, consumption and generation of hour H complete by H+2:35, and GİP trades of
-- hour H in one batch between H+1:01 and H+1:05. The hourly run starts at :10 for that batch.
-- So at T-2h the newest known values are trades made in hour T-3 or earlier,
-- consumption and generation of hour T-5 and SMF of hour T-8. For hours further ahead the ASOF
-- joins return the newest value there is.
WITH targets AS (
  SELECT
    date,
    hour,
    date + TO_HOURS(hour) AS ts,
    forecasted_load_mwh - LAG(forecasted_load_mwh) OVER (ORDER BY date, hour) AS load_ramp,
    LEAD(forecasted_load_mwh) OVER (ORDER BY date, hour) - forecasted_load_mwh AS load_ramp_next
  FROM {{ ref('stg_load_estimation') }}
), gip AS (
  SELECT
    date,
    hour,
    SUM(price_try * quantity_mwh) / SUM(quantity_mwh) AS gip_vwap_try,
    -- the last two hours of trading
    SUM(price_try * quantity_mwh) FILTER (trade_date + TO_HOURS(trade_hour) >= date + TO_HOURS(hour) - INTERVAL '4' HOUR)
    / SUM(quantity_mwh) FILTER (trade_date + TO_HOURS(trade_hour) >= date + TO_HOURS(hour) - INTERVAL '4' HOUR) AS gip_last_try,
    STDDEV(price_try) AS gip_price_sd,
    ARG_MAX(price_try, (traded_at, CAST(id AS BIGINT))) AS last_trade_try,
    -- the last 15 minutes before T-2h, and the 45 minutes before them
    SUM(price_try * quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '135' MINUTE)
    / SUM(quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '135' MINUTE) AS gip_15min_try,
    SUM(price_try * quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '180' MINUTE AND traded_at < date + TO_HOURS(hour) - INTERVAL '135' MINUTE)
    / SUM(quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '180' MINUTE AND traded_at < date + TO_HOURS(hour) - INTERVAL '135' MINUTE) AS gip_45min_before_try,
    SUM(price_try * quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '180' MINUTE)
    / SUM(quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '180' MINUTE) AS gip_60min_try,
    COALESCE(SUM(quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '135' MINUTE), 0)
    / SUM(quantity_mwh) FILTER (traded_at >= date + TO_HOURS(hour) - INTERVAL '180' MINUTE) AS gip_15min_share
  FROM {{ ref('stg_idm_transactions') }}
  WHERE
    NOT is_multi_hour_block
    AND trade_date + TO_HOURS(trade_hour) <= date + TO_HOURS(hour) - INTERVAL '3' HOUR
  GROUP BY
    date,
    hour
), gip_prev AS (
  -- the contract of the hour before, from trades made by the same moment
  SELECT
    date + TO_HOURS(hour) + INTERVAL '1' HOUR AS ts,
    SUM(price_try * quantity_mwh) / SUM(quantity_mwh) AS gip_vwap_try
  FROM {{ ref('stg_idm_transactions') }}
  WHERE
    NOT is_multi_hour_block
    AND trade_date + TO_HOURS(trade_hour) <= date + TO_HOURS(hour) - INTERVAL '2' HOUR
  GROUP BY
    ts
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
), supply AS (
  -- Generation minus the plan (KGÜP). Solar stays out of the total: since 2025 its
  -- plan runs about 3,500 MWh above its generation all year round.
  SELECT
    g.date + TO_HOURS(g.hour) AS ts,
    g.wind_generation_mwh - d.wind_mwh AS wind,
    g.river_generation_mwh - d.river_hydro_mwh AS river,
    g.dam_generation_mwh - d.dam_hydro_mwh AS dam,
    g.gas_generation_mwh - d.natural_gas_mwh AS gas,
    g.solar_generation_mwh - d.solar_mwh AS solar,
    g.total_generation_mwh - g.solar_generation_mwh - d.total_planned_mwh + d.solar_mwh AS total
  FROM {{ ref('stg_generation') }} AS g
  JOIN {{ ref('stg_dpp') }} AS d
    ON d.date = g.date AND d.hour = g.hour
), supply_gap AS (
  SELECT
    s.*,
    AVG(s.total) OVER (ORDER BY s.ts ROWS BETWEEN 23 PRECEDING AND CURRENT ROW) AS total_24h,
    s.solar - y.solar AS solar_vs_yesterday
  FROM supply AS s
  LEFT JOIN supply AS y
    ON y.ts = s.ts - INTERVAL '24' HOUR
)
SELECT
  t.date,
  t.hour,
  -- Change from the hour before and to the hour after, day-ahead price and load forecast.
  -- The production plan is left out: it is still revised after it is published.
  p.ptf_try - pp.ptf_try AS ptf_ramp,
  pn.ptf_try - p.ptf_try AS ptf_ramp_next,
  t.load_ramp,
  t.load_ramp_next,
  tf.temperature_forecast_c,
  tf.temperature_forecast_c - ty.temperature_forecast_c AS temperature_change_24h,
  g.gip_vwap_try - p.ptf_try AS gip_ptf_gap,
  COALESCE(g.gip_last_try, g.gip_vwap_try) - p.ptf_try AS gip_last_gap,
  COALESCE(g.gip_last_try, g.gip_vwap_try) - g.gip_vwap_try AS gip_momentum,
  g.gip_price_sd,
  -- No trade in the last 15 minutes (always so for hours further ahead): the last trade stands in.
  COALESCE(g.gip_15min_try, g.last_trade_try) - p.ptf_try AS gip_15min_gap,
  COALESCE(g.gip_15min_try, g.last_trade_try)
  - COALESCE(g.gip_45min_before_try, g.gip_60min_try, g.gip_vwap_try) AS gip_15min_move,
  g.last_trade_try - p.ptf_try AS gip_last_trade_gap,
  g.gip_15min_share,
  gp.gip_vwap_try - pp.ptf_try AS gip_prev_hour_gap,
  sg.gap AS smf_ptf_gap_last,
  sg.gap_24h AS smf_ptf_gap_24h,
  ls.surprise AS load_surprise_last,
  ls.surprise_24h AS load_surprise_24h,
  su.total AS supply_gap_total,
  su.total_24h AS supply_gap_24h,
  su.wind AS supply_gap_wind,
  su.river AS supply_gap_river,
  su.dam AS supply_gap_dam,
  su.gas AS supply_gap_gas,
  su.solar_vs_yesterday AS supply_gap_solar_vs_yesterday
FROM targets AS t
LEFT JOIN gip AS g
  ON g.date = t.date AND g.hour = t.hour
LEFT JOIN {{ ref('mart_ptf_realized') }} AS p
  ON p.date = t.date AND p.hour = t.hour
LEFT JOIN gip_prev AS gp
  ON gp.ts = t.ts
LEFT JOIN {{ ref('mart_ptf_realized') }} AS pp
  ON pp.date + TO_HOURS(pp.hour) = t.ts - INTERVAL '1' HOUR
LEFT JOIN {{ ref('mart_ptf_realized') }} AS pn
  ON pn.date + TO_HOURS(pn.hour) = t.ts + INTERVAL '1' HOUR
LEFT JOIN {{ ref('stg_temperature_forecast') }} AS tf
  ON tf.date = t.date AND tf.hour = t.hour
LEFT JOIN {{ ref('stg_temperature_forecast') }} AS ty
  ON ty.date = t.date - INTERVAL '1' DAY AND ty.hour = t.hour
ASOF LEFT JOIN smf_gap AS sg
  ON t.ts - INTERVAL '8' HOUR >= sg.ts
ASOF LEFT JOIN load_surprise AS ls
  ON t.ts - INTERVAL '5' HOUR >= ls.ts
ASOF LEFT JOIN supply_gap AS su
  ON t.ts - INTERVAL '5' HOUR >= su.ts
