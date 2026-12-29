{{ config(materialized='table') }}

-- models/marts/mart_smf_lag_features.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- mart_smf_lag_features: SMF 2-stage forecaster (direction classifier + price
-- regressor) feature store — backtest/training-oriented (only rows whose SMF
-- is already settled; see mart_smf_forward_features.sql for genuinely-future
-- prediction).
-- Extends mart_ml_features (already has ptf_try, weather, RES/load forecasts,
-- actual generation, and 24h-lag DGP signals — yal_lag24/yat_lag24/net_dgp_lag24
-- — see mart_ml_features.sql) with:
-- - system_direction: the Stage-1 classifier's TARGET label for this hour
-- (ENERGY_DEFICIT / ENERGY_SURPLUS / IN_BALANCE), from stg_system_direction.
-- - smf_try lag/rolling features, mirroring mart_ptf_lag_features.sql's exact
-- LAG-window technique for ptf_try.
-- - system_direction_lag_8h: persistence input feature (NOT the target).
-- Lag design (2026-08-15 investigation — see plans/federated-rolling-dragon.md):
-- - smf_try_lag_24h/168h: same "leakage-free" discipline mart_ptf_lag_features
-- already uses for smf_try — always resolvable, EPİAŞ SMF is fully settled
-- by then regardless of ingestion timing.
-- - smf_try_lag_8h / system_direction_lag_8h: NEW — genuinely fresh, same-day
-- signals. Confirmed live (2026-08-15) that EPIAS publishes SMF at the
-- official S+5 lag (Kurul Kararı 10711, row 53) and that the pipeline's
-- get_smf() can now reach it (see epias_client.py's _safe_end_iso fix) —
-- these are 8-hour LAG() windows (S+5, seen from 2h before delivery), not day-shifted joins, since a single
-- row-ordered LAG(x, 8) already crosses midnight correctly as long as the
-- underlying hourly series has no gaps (same assumption mart_ptf_lag_features
-- already relies on for its own 24h/168h lags).
-- ─────────────────────────────────────────────────────────────────────────────
WITH base AS (
  -- See mart_ptf_lag_features.sql's note on why window functions always run
  -- over the FULL mart_ml_features history even in incremental runs — same
  -- rationale applies here (mart_ml_features is small; the MERGE target
  -- below already restricts what actually gets written).
  SELECT
    ml.*,
    sd.system_direction,
    ms.* EXCLUDE (date, hour)
  FROM {{ ref('mart_ml_features') }} AS ml
  LEFT JOIN {{ ref('mart_smf_market_signals') }} AS ms
    ON ml.date = ms.date AND ml.hour = ms.hour
  LEFT JOIN {{ ref('stg_system_direction') }} AS sd
    ON ml.date = sd.date AND ml.hour = sd.hour
), with_lags AS (
  SELECT
    base.*,
    CAST(base.date AS TIMESTAMP) AT TIME ZONE 'Asia/Istanbul' + INTERVAL (CAST(base.hour AS BIGINT)) HOUR AS datetime,
    -- SMF lag / rolling özellikleri — mart_ptf_lag_features.sql'deki
    -- LAG(smf_try, N) tekniğinin birebir aynısı.
    LAG(base.smf_try, 24) OVER (ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST) AS smf_try_lag_24h,
    LAG(base.smf_try, 168) OVER (ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST) AS smf_try_lag_168h,
    -- Windows end at T-8: the forecast is made 2 hours before delivery, when the
    -- newest published SMF is hour T-8 (see mart_smf_market_signals.sql).
    AVG(base.smf_try) OVER (
      ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST
      ROWS BETWEEN 31 PRECEDING AND 8 PRECEDING
    ) AS smf_rolling_avg_24h,
    MAX(base.smf_try) OVER (
      ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST
      ROWS BETWEEN 31 PRECEDING AND 8 PRECEDING
    ) AS smf_rolling_max_24h,
    MIN(base.smf_try) OVER (
      ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST
      ROWS BETWEEN 31 PRECEDING AND 8 PRECEDING
    ) AS smf_rolling_min_24h,
    AVG(base.smf_try) OVER (
      ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST
      ROWS BETWEEN 175 PRECEDING AND 8 PRECEDING
    ) AS smf_rolling_avg_168h,
    -- Taze (8 saat) sinyaller — 2026-08-15 aynı-gün SMF düzeltmesiyle
    -- mümkün oldu (bkz. dosya başlığı).
    LAG(base.smf_try, 8) OVER (ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST) AS smf_try_lag_8h,
    LAG(base.system_direction, 8) OVER (ORDER BY base.date NULLS FIRST, base.hour NULLS FIRST) AS system_direction_lag_8h
  FROM base
)
SELECT
  *
FROM with_lags
