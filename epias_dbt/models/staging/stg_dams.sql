{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME: s.date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE), "21:00 UTC'nin önceki günü" gibi bir zaman
-- damgasını (= 00:00 TRT, o günün BAŞLANGICI) yanlışlıkla bir önceki takvim
-- gününe etiketliyordu — 3 saatlik nadir bir sınır durumu değil, dams'ın her
-- günkü "as of" zaman damgası tutarlı biçimde bu aralıkta olduğu için
-- SİSTEMATİK bir 1-gün kayması (bkz. stg_pricing.sql'in aynı sınıf notu).
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(damId AS BIGINT) AS dam_id,
  CAST(basinName AS TEXT) AS basin_name,
  CAST(damName AS TEXT) AS dam_name,
  CAST(activeVolume AS DOUBLE) AS active_volume
FROM {{ source('silver', 'dams') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(damId AS BIGINT)
    ORDER BY s.date DESC
  ) = 1
