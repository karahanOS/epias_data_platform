{{ config(materialized='table') }}

-- Fixed 2026-08-25 (cost investigation): was materialized='table' — a full
-- rebuild reading the ENTIRE stg_idm_transactions table from scratch every
-- hour, with no incremental logic at all. Confirmed via
-- INFORMATION_SCHEMA.JOBS_BY_PROJECT as the single largest BigQuery cost in
-- the project (587 MiB/run, ~82% of total spend concentrated across this
-- model and 3 siblings that independently re-aggregate the same raw
-- transaction table). Switched to incremental + insert_overwrite with a
-- 7-day window — stg_idm_transactions is natively partitioned, so a plain
-- filtered SELECT prunes correctly (this isn't the MERGE-doesn't-prune case,
-- since insert_overwrite's read step is a plain SELECT).
SELECT
  trade_date,
  trade_hour AS hour,
  contract_name,
  COUNT(id) AS total_transaction_count,
  AVG(price_try) AS avg_transaction_price_try,
  SUM(quantity_mwh) AS total_volume_mwh,
  SUM(price_try * quantity_mwh) AS total_transaction_value_try
FROM {{ ref('stg_idm_transactions') }}
GROUP BY
  1,
  2,
  3
