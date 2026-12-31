{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini (UTC 21-23, önceki
-- takvim günü) yanlış tarihe etiketliyordu (bkz. stg_pricing.sql'in aynı
-- notu). Bu tablo mart_ml_features'ı besliyor — ML eğitim verisi etkileniyor.
WITH deduped AS (
  SELECT
    CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
    CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT) AS hour,
    -- Kaynak Tablodaki Gerçek Kolonlar
    CAST(total AS DOUBLE) AS total_generation_mwh,
    CAST(naturalGas AS DOUBLE) AS gas_generation_mwh,
    CAST(dammedHydro AS DOUBLE) AS dam_generation_mwh,
    CAST(lignite AS DOUBLE) AS lignite_generation_mwh,
    CAST(river AS DOUBLE) AS river_generation_mwh,
    CAST(importCoal AS DOUBLE) AS imported_coal_generation_mwh,
    CAST(wind AS DOUBLE) AS wind_generation_mwh,
    CAST(sun AS DOUBLE) AS solar_generation_mwh,
    CAST(fueloil AS DOUBLE) AS fueloil_generation_mwh,
    CAST(geothermal AS DOUBLE) AS geothermal_generation_mwh,
    CAST(asphaltiteCoal AS DOUBLE) AS asphaltite_coal_generation_mwh,
    CAST(blackCoal AS DOUBLE) AS black_coal_generation_mwh,
    CAST(biomass AS DOUBLE) AS biomass_generation_mwh,
    CAST(naphta AS DOUBLE) AS naphtha_generation_mwh,
    CAST(lng AS DOUBLE) AS lng_generation_mwh,
    CAST(importExport AS DOUBLE) AS import_export_mwh,
    CAST(wasteheat AS DOUBLE) AS waste_heat_generation_mwh,
    ROW_NUMBER() OVER (
      PARTITION BY CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT)
      ORDER BY year DESC, month DESC, day DESC -- the same hour can sit in two day files: the later fetch wins
    -- API'den aynı saat için gelen olası çift kayıtları önlemek için Row Number
    ) AS rn
  FROM {{ source('silver', 'generation') }}
)
SELECT
  *
  EXCLUDE (rn)
FROM deduped
WHERE
  rn = 1
  -- EPİAŞ fills an hour in steps: 07:00 had 18,226 MWh at 08:33, 34,346 at 09:20 and 36,187 from 09:35
  AND date + TO_HOURS(hour) <= CAST(NOW() AT TIME ZONE 'Asia/Istanbul' AS TIMESTAMP) - INTERVAL '3' HOUR
