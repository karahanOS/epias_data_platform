{{ config(materialized='table') }}

SELECT
  p.date,
  p.hour,
  p.ptf_try,
  smf.smf_try,
  l.forecasted_load_mwh,
  r.forecasted_res_mwh,
  (
    l.forecasted_load_mwh - r.forecasted_res_mwh
  ) AS forecasted_residual_load_mwh,
  (
    r.forecasted_res_mwh / NULLIF(l.forecasted_load_mwh, 0)
  ) * 100 AS renewable_penetration_pct
FROM {{ ref('stg_pricing') }} AS p
LEFT JOIN {{ ref('stg_smf') }} AS smf
  ON p.date = smf.date AND p.hour = smf.hour
LEFT JOIN {{ ref('stg_load_estimation') }} AS l
  ON p.date = l.date AND p.hour = l.hour
LEFT JOIN {{ ref('stg_res_forecast') }} AS r
  ON p.date = r.date AND p.hour = r.hour
