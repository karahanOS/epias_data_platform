{{ config(materialized='table') }}

-- ─────────────────────────────────────────────────────────────────────────────
-- mart_smf_forward_features: Genuine forward feature set for SMF 2-stage
-- forecasting (direction classifier + price regressor), mirroring
-- mart_ptf_forward_features.sql's leak-free discipline exactly — driven by
-- stg_load_estimation (LEP), which extends into genuinely-future dates ahead
-- of GÖP/PTF/SMF publication.
-- Difference from mart_ptf_forward_features.sql: PTF is a SAFE, KNOWN input
-- feature here (not the target) — PTF for any given hour is fixed ~14:00 TRT
-- the day before delivery, so by the time we're forecasting SMF for that hour
-- (whether later today or a future day), PTF is already known. ptf_try below
-- is the price for that hour, or the latest known price for the same hour of day
-- when the target's own day-ahead auction hasn't cleared yet.
-- smf_try_lag_24h falls back to the latest settled day for the same hour. smf_try_lag_8h
-- / system_direction_lag_8h are NEW (2026-08-15 same-day SMF fix — see
-- mart_smf_lag_features.sql's header) and use the same frozen-latest-value +
-- lead-time decay pattern ADR-0005 already established for ptf_lag_1h,
-- because a target hour less than 8h out can't resolve a real "8h-ago" join
-- (that timestamp is itself still in the future). The 5h decay constant is
-- SMF's own publication lag, not PTF's 24h, since the
-- staleness of this signal is naturally measured in multiples of it.
-- ─────────────────────────────────────────────────────────────────────────────
WITH targets AS (
  SELECT
    date,
    hour,
    forecasted_load_mwh
  FROM {{ ref('stg_load_estimation') }}
), res_forecast AS (
  SELECT
    date,
    hour,
    forecasted_res_mwh
  FROM {{ ref('stg_res_forecast') }}
-- ADR-0006 fallback (see mart_ptf_forward_features.sql) — identical rationale.
), res_forecast_hourly_avg AS (
  SELECT
    hour,
    AVG(forecasted_res_mwh) AS avg_res_by_hour
  FROM {{ ref('stg_res_forecast') }}
  WHERE
    date >= (
      CAST(CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Istanbul' AS DATE) - INTERVAL '14' DAY
    )
  GROUP BY
    hour
), aic AS (
  SELECT
    date,
    hour,
    total_aic_mwh
  FROM {{ ref('stg_aic') }}
), aic_hourly_avg AS (
  SELECT
    hour,
    AVG(total_aic_mwh) AS avg_aic_by_hour
  FROM {{ ref('stg_aic') }}
  WHERE
    date >= (
      CAST(CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Istanbul' AS DATE) - INTERVAL '14' DAY
    )
  GROUP BY
    hour
), outages AS (
  SELECT
    date,
    hour,
    known_outage_mw
  FROM {{ ref('stg_outages_hourly') }}
-- "Lag 24" inputs: the most recent earlier day whose value for this hour is known.
-- That is yesterday when it has settled, as in training, and the day before for
-- tomorrow's later hours. Never 0 for "not known yet".
), settled AS (
  SELECT
    date,
    hour,
    dgp_smf_try,
    yal_delivered_mwh,
    yat_delivered_mwh,
    net_dgp_mwh
  FROM {{ ref('mart_cross_market_spread') }}
  WHERE
    NOT dgp_smf_try IS NULL
), settled_gip AS (
  SELECT
    date,
    hour,
    arbitrage_opportunity_score,
    gip_gop_spread_try
  FROM {{ ref('mart_cross_market_spread') }}
  WHERE
    NOT dgp_smf_try IS NULL
    AND NOT gip_vwap_try IS NULL
    -- the newest trade day is still being filled
    AND date < (SELECT MAX(trade_date) FROM {{ ref('stg_idm_transactions') }})
-- PTF for the target hour itself — safe, known ahead (see header). Coalesces
-- final PTF with pre-appeal K.PTF, same "best known real price" source
-- ptf_inference.py's own forward anti-join already relies on.
), ptf_target AS (
  SELECT
    date,
    hour,
    ptf_try,
    ptf_try - LAG(ptf_try) OVER (ORDER BY date, hour) AS ptf_ramp,
    LEAD(ptf_try) OVER (ORDER BY date, hour) - ptf_try AS ptf_ramp_next
  FROM {{ ref('mart_ptf_realized') }}
), smf_lag168 AS (
  SELECT
    date,
    hour,
    smf_try
  FROM {{ ref('stg_smf') }}
-- Frozen snapshot: the single latest SETTLED SMF + its 168h rolling average,
-- reused (with lead-time decay below) as smf_try_lag_8h for every hour in the
-- forecast batch — mirrors mart_ptf_forward_features.sql's latest_settled CTE.
), latest_settled_smf AS (
  SELECT
    CAST(date AS TIMESTAMP) AT TIME ZONE 'Asia/Istanbul' + INTERVAL (hour) HOUR AS frozen_datetime,
    smf_try AS frozen_smf_lag_8h,
    AVG(smf_try) OVER (
      ORDER BY date NULLS FIRST, hour NULLS FIRST
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS frozen_smf_rolling_avg_24h,
    MAX(smf_try) OVER (
      ORDER BY date NULLS FIRST, hour NULLS FIRST
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS frozen_smf_rolling_max_24h,
    MIN(smf_try) OVER (
      ORDER BY date NULLS FIRST, hour NULLS FIRST
      ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    ) AS frozen_smf_rolling_min_24h,
    AVG(smf_try) OVER (
      ORDER BY date NULLS FIRST, hour NULLS FIRST
      ROWS BETWEEN 167 PRECEDING AND CURRENT ROW
    ) AS frozen_smf_rolling_avg_168h,
    ROW_NUMBER() OVER (ORDER BY date DESC, hour DESC) AS rn
  FROM {{ ref('stg_smf') }}
  QUALIFY
    rn = 1
-- Frozen latest known system direction — categorical persistence feature, no
-- numeric decay applies; the model learns staleness via lead_hours itself.
), latest_settled_direction AS (
  SELECT
    sd.system_direction AS frozen_system_direction_lag_8h,
    ROW_NUMBER() OVER (ORDER BY sd.date DESC, sd.hour DESC) AS rn
  FROM {{ ref('stg_system_direction') }} AS sd
  QUALIFY
    rn = 1
), joined AS (
  SELECT
    t.date,
    t.hour,
    CAST(t.date AS TIMESTAMP) AT TIME ZONE 'Asia/Istanbul' + INTERVAL (t.hour) HOUR AS datetime,
    CASE
      WHEN 0 IS NULL
      OR DATE_SUB(
        'HOUR',
        ls.frozen_datetime,
        CAST(t.date AS TIMESTAMP) AT TIME ZONE 'Asia/Istanbul' + INTERVAL (t.hour) HOUR
      ) IS NULL
      THEN NULL
      ELSE GREATEST(
        0,
        DATE_SUB(
          'HOUR',
          ls.frozen_datetime,
          CAST(t.date AS TIMESTAMP) AT TIME ZONE 'Asia/Istanbul' + INTERVAL (t.hour) HOUR
        )
      )
    END AS lead_hours,
    t.forecasted_load_mwh,
    COALESCE(rf.forecasted_res_mwh, rha.avg_res_by_hour, 0) AS forecasted_res_mwh,
    (
      t.forecasted_load_mwh - COALESCE(rf.forecasted_res_mwh, rha.avg_res_by_hour, 0)
    ) AS forecasted_residual_load_mwh,
    CASE
      WHEN COALESCE(a.total_aic_mwh, aha.avg_aic_by_hour) <> 0
      THEN (
        t.forecasted_load_mwh - COALESCE(rf.forecasted_res_mwh, rha.avg_res_by_hour, 0)
      ) / COALESCE(a.total_aic_mwh, aha.avg_aic_by_hour)
      ELSE NULL
    END AS capacity_utilization_ratio,
    COALESCE(o.known_outage_mw, 0) AS known_outage_mw,
    sg.arbitrage_opportunity_score AS arb_score_lag24,
    st.yal_delivered_mwh AS yal_lag24,
    st.yat_delivered_mwh AS yat_lag24,
    st.net_dgp_mwh AS net_dgp_lag24,
    sg.gip_gop_spread_try AS gip_gop_spread_lag24,
    ms.* EXCLUDE (date, hour, ptf_ramp, ptf_ramp_next),
    pt.ptf_try AS ptf_try,
    pt.ptf_ramp,
    pt.ptf_ramp_next,
    st.dgp_smf_try AS smf_try_lag_24h,
    sl168.smf_try AS smf_try_lag_168h,
    ls.frozen_smf_lag_8h AS raw_smf_try_lag_8h,
    ls.frozen_smf_rolling_avg_24h AS raw_smf_rolling_avg_24h,
    ls.frozen_smf_rolling_max_24h AS raw_smf_rolling_max_24h,
    ls.frozen_smf_rolling_min_24h AS raw_smf_rolling_min_24h,
    ls.frozen_smf_rolling_avg_168h AS smf_rolling_avg_168h,
    ld.frozen_system_direction_lag_8h AS system_direction_lag_8h
  FROM targets AS t
  LEFT JOIN res_forecast AS rf
    ON rf.date = t.date AND rf.hour = t.hour
  LEFT JOIN res_forecast_hourly_avg AS rha
    ON rha.hour = t.hour
  LEFT JOIN aic AS a
    ON a.date = t.date AND a.hour = t.hour
  LEFT JOIN aic_hourly_avg AS aha
    ON aha.hour = t.hour
  LEFT JOIN outages AS o
    ON o.date = t.date AND o.hour = t.hour
  ASOF LEFT JOIN settled AS st
    ON st.hour = t.hour AND t.date > st.date
  ASOF LEFT JOIN settled_gip AS sg
    ON sg.hour = t.hour AND t.date > sg.date
  -- before the day-ahead auction clears, the latest known price for the same hour
  ASOF LEFT JOIN ptf_target AS pt
    ON pt.hour = t.hour AND t.date >= pt.date
  LEFT JOIN {{ ref('mart_smf_market_signals') }} AS ms
    ON ms.date = t.date AND ms.hour = t.hour
  LEFT JOIN smf_lag168 AS sl168
    ON sl168.date = (
      t.date - INTERVAL '7' DAY
    ) AND sl168.hour = t.hour
  CROSS JOIN latest_settled_smf AS ls
  CROSS JOIN latest_settled_direction AS ld
)
SELECT
  date,
  hour,
  datetime,
  lead_hours,
  forecasted_load_mwh,
  forecasted_res_mwh,
  forecasted_residual_load_mwh,
  capacity_utilization_ratio,
  known_outage_mw,
  arb_score_lag24,
  yal_lag24,
  yat_lag24,
  net_dgp_lag24,
  gip_gop_spread_lag24,
  ptf_ramp,
  ptf_ramp_next,
  load_ramp,
  load_ramp_next,
  temperature_forecast_c,
  temperature_change_24h,
  gip_ptf_gap,
  gip_last_gap,
  gip_momentum,
  gip_price_sd,
  gip_prev_hour_gap,
  smf_ptf_gap_last,
  smf_ptf_gap_24h,
  load_surprise_last,
  load_surprise_24h,
  supply_gap_total,
  supply_gap_24h,
  supply_gap_wind,
  supply_gap_river,
  supply_gap_dam,
  supply_gap_gas,
  supply_gap_solar_vs_yesterday,
  ptf_try,
  smf_try_lag_24h,
  smf_try_lag_168h,
  system_direction_lag_8h,
  -- lead_hours counts from the latest settled hour. Up to 8 the value is at least as
  -- fresh as smf_try_lag_8h in training, so it is used as is; beyond that it decays
  -- toward the 168h average.
  EXP(-GREATEST(lead_hours - 8, 0) / 5) * raw_smf_try_lag_8h + (
    1 - EXP(-GREATEST(lead_hours - 8, 0) / 5)
  ) * smf_rolling_avg_168h AS smf_try_lag_8h,
  EXP(-GREATEST(lead_hours - 8, 0) / 5) * raw_smf_rolling_avg_24h + (
    1 - EXP(-GREATEST(lead_hours - 8, 0) / 5)
  ) * smf_rolling_avg_168h AS smf_rolling_avg_24h,
  EXP(-GREATEST(lead_hours - 8, 0) / 5) * raw_smf_rolling_max_24h + (
    1 - EXP(-GREATEST(lead_hours - 8, 0) / 5)
  ) * smf_rolling_avg_168h AS smf_rolling_max_24h,
  EXP(-GREATEST(lead_hours - 8, 0) / 5) * raw_smf_rolling_min_24h + (
    1 - EXP(-GREATEST(lead_hours - 8, 0) / 5)
  ) * smf_rolling_avg_168h AS smf_rolling_min_24h,
  smf_rolling_avg_168h
FROM joined
