{{ config(materialized='table') }}

-- NOTE: Turkey is permanently UTC+3 (no DST since 2016).
-- Silver pricing.date is a UTC TIMESTAMP (written by parse_epias_timestamp in Spark).
-- We convert to Turkish local date/hour so that the unique_key (date, hour) aligns
-- with all other hourly staging tables (stg_load_estimation, stg_dam_clearing,
-- stg_aic, stg_price_ind_bid, stg_generation) which carry Turkish local hours via
-- their time/hour string fields.  Without this conversion every JOIN in
-- mart_ml_features and mart_forecasted_residual_load silently returns NULL because
-- UTC hour 19 ≠ Turkish hour 22 for the same physical slot.
-- Column mapping (EPIAS API actual field names → dbt alias):
-- price     → ptf_try   (API returns "price", not "mcp" despite Swagger spec)
-- priceUsd  → ptf_usd
-- priceEur  → ptf_eur
-- smp/sdf   → not read here; stg_smf uses the separate BPM endpoint
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(price AS DOUBLE) AS ptf_try,
  CAST(priceUsd AS DOUBLE) AS ptf_usd,
  CAST(priceEur AS DOUBLE) AS ptf_eur
FROM {{ source('silver', 'pricing') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul')
    ORDER BY s.date DESC
  ) = 1
