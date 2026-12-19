{{ config(materialized='table') }}

SELECT
  CAST(CAST(s.date AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM s.date AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(toplam AS DOUBLE) AS total_aic_mwh,
  CAST(dogalgaz AS DOUBLE) AS gas_aic_mwh,
  CAST(ruzgar AS DOUBLE) AS wind_aic_mwh,
  CAST(linyit AS DOUBLE) AS lignite_aic_mwh,
  CAST(tasKomur AS DOUBLE) AS hard_coal_aic_mwh,
  CAST(ithalKomur AS DOUBLE) AS imported_coal_aic_mwh,
  CAST(fuelOil AS DOUBLE) AS fueloil_aic_mwh,
  CAST(jeotermal AS DOUBLE) AS geothermal_aic_mwh,
  CAST(barajli AS DOUBLE) AS dam_aic_mwh,
  CAST(nafta AS DOUBLE) AS naphtha_aic_mwh,
  CAST(biokutle AS DOUBLE) AS biomass_aic_mwh,
  CAST(akarsu AS DOUBLE) AS river_aic_mwh,
  CAST(gunes AS DOUBLE) AS solar_aic_mwh
FROM {{ source('silver', 'aic') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(s.date AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM s.date AT TIME ZONE 'Asia/Istanbul')
    ORDER BY s.date DESC
  ) = 1
