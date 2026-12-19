{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME: s.date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini (UTC 21-23, önceki
-- takvim günü) yanlış tarihe etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
-- `hour`, ayrı bir ham `time` alanından geliyor (zaten TRT-yerel) — dokunulmadı.
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(lep AS DOUBLE) AS forecasted_load_mwh
FROM {{ source('silver', 'load_estimation') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT)
    ORDER BY s.date DESC
  ) = 1
