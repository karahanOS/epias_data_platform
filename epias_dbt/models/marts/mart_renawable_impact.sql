{{ config(materialized='table') }}

WITH licensed_gen AS (
  SELECT
    date,
    hour,
    total_generation_mwh AS total_licensed_mwh,
    (
      COALESCE(wind_generation_mwh, 0) + COALESCE(solar_generation_mwh, 0) + COALESCE(river_generation_mwh, 0) + COALESCE(geothermal_generation_mwh, 0) + COALESCE(biomass_generation_mwh, 0)
    ) AS licensed_renewable_mwh
  FROM {{ ref('stg_generation') }} AS lg
), unlicensed_gen AS (
  SELECT
    date,
    hour,
    total_unlicensed_mwh
  FROM {{ ref('stg_unlicensed_generation') }} AS ug
), dam_demand AS (
  SELECT
    date,
    hour,
    matched_bids_mwh AS total_demand_mwh
  FROM {{ ref('stg_dam_clearing') }} AS d
), pricing AS (
  SELECT
    date,
    hour,
    ptf_try
  FROM {{ ref('stg_pricing') }} AS p
)
SELECT
  lg.date,
  lg.hour,
  p.ptf_try,
  d.total_demand_mwh,
  lg.licensed_renewable_mwh,
  COALESCE(ug.total_unlicensed_mwh, 0) AS total_unlicensed_mwh,
  (
    lg.licensed_renewable_mwh + COALESCE(ug.total_unlicensed_mwh, 0)
  ) AS total_green_energy_mwh,
  (
    d.total_demand_mwh - (
      lg.licensed_renewable_mwh + COALESCE(ug.total_unlicensed_mwh, 0)
    )
  ) AS residual_load_mwh
FROM licensed_gen AS lg
LEFT JOIN unlicensed_gen AS ug
  ON lg.date = ug.date AND lg.hour = ug.hour
LEFT JOIN dam_demand AS d
  ON lg.date = d.date AND lg.hour = d.hour
LEFT JOIN pricing AS p
  ON lg.date = p.date AND lg.hour = p.hour
