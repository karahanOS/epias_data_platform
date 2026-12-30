-- A missing input reaches the model as 0 TL / 0 MWh, so future hours must have none.
SELECT
  date,
  hour
FROM {{ ref('mart_smf_forward_features') }}
WHERE
  datetime > CURRENT_TIMESTAMP
  AND (
    ptf_try IS NULL OR smf_try_lag_24h IS NULL OR smf_try_lag_168h IS NULL
    OR arb_score_lag24 IS NULL OR net_dgp_lag24 IS NULL OR smf_try_lag_8h IS NULL
    OR smf_ptf_gap_last IS NULL OR load_surprise_last IS NULL
    OR supply_gap_total IS NULL OR supply_gap_solar_vs_yesterday IS NULL
    OR temperature_change_24h IS NULL OR forecasted_load_mwh IS NULL OR capacity_utilization_ratio IS NULL
  )
