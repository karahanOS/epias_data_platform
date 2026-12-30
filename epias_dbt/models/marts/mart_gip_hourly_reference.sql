{{ config(materialized='table') }}

-- ─────────────────────────────────────────────────────────────────────────────
-- mart_gip_hourly_reference: hourly GİP (intraday market) volume-weighted
-- average price — the reference "true up now" cost/value used by
-- mart_smf_trading_signal.sql's expected-value comparison against letting an
-- imbalance settle at (predicted) SMF. Sourced from stg_idm_transactions,
-- already ingested at per-transaction granularity (ADR-08).
-- VWAP, not a bid/ask quote: this is a realized-average proxy for "what GİP
-- cost this hour," not a live order-book price. Adequate for backtesting
-- (it's exactly what actually happened), understates real execution cost for
-- a live signal (no spread/slippage) — see ADR-08's Consequences section.
-- Fixed 2026-08-25 (cost investigation): was incremental_strategy='merge',
-- which — like stg_idm_transactions before it — scans the ENTIRE
-- stg_idm_transactions table every run regardless of predicate (confirmed:
-- BigQuery's MERGE doesn't prune, full stop, same finding as that earlier
-- fix). Switched to insert_overwrite, the same fix already validated there.
-- Unlike that fix, no separate intermediate model is needed here —
-- stg_idm_transactions is now a NATIVE partitioned table (not external), and
-- insert_overwrite's read step is a plain SELECT, not a MERGE, so a literal
-- WHERE filter prunes correctly on its own.
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
  date,
  hour,
  CASE
    WHEN SUM(quantity_mwh) <> 0
    THEN SUM(price_try * quantity_mwh) / SUM(quantity_mwh)
    ELSE NULL
  END AS gip_vwap_try,
  -- Trades in the clock hour two hours before delivery: the forecast comes at ten past
  -- and trading ends 60 minutes before delivery, so only these prices can still be had.
  SUM(price_try * quantity_mwh) FILTER (WHERE is_last_trading_hour)
    / NULLIF(SUM(quantity_mwh) FILTER (WHERE is_last_trading_hour), 0) AS gip_last_hour_vwap_try,
  SUM(quantity_mwh) AS gip_volume_mwh,
  COUNT(*) AS gip_transaction_count
FROM (
  SELECT
    *,
    trade_date + TO_HOURS(trade_hour) = date + TO_HOURS(hour - 2) AS is_last_trading_hour
  FROM {{ ref('stg_idm_transactions') }}
)
WHERE
  NOT is_multi_hour_block
GROUP BY
  date,
  hour
