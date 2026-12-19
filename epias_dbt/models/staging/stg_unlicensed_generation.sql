{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
WITH deduped AS (
  SELECT
    CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
    CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
    CAST(toplam AS DOUBLE) AS total_unlicensed_mwh,
    CAST(ruzgar AS DOUBLE) AS wind_unlicensed_mwh,
    CAST(gunes AS DOUBLE) AS solar_unlicensed_mwh,
    CAST(biyokutle AS DOUBLE) AS biomass_unlicensed_mwh,
    CAST(biyogaz AS DOUBLE) AS biogas_unlicensed_mwh,
    CAST(kanalTipi AS DOUBLE) AS canal_unlicensed_mwh,
    CAST(diger AS DOUBLE) AS other_unlicensed_mwh,
    ROW_NUMBER() OVER (
      PARTITION BY CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT)
      ORDER BY _record_hash DESC
    ) AS rn
  FROM {{ source('silver', 'unlicensed') }}
)
SELECT
  *
  EXCLUDE (rn)
FROM deduped
WHERE
  rn = 1
