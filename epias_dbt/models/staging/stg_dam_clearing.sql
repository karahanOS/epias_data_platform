{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME (bkz. stg_dam_clearing_by_org.sql'in aynı notu, ve
-- stg_pricing.sql'in orijinal deseni): s.date UTC bir TIMESTAMP; Asia/Istanbul'a
-- çevirmeden çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış
-- tarihe etiketliyordu. hour de aynı desene uyumlu olsun diye timestamp'ten
-- yeniden türetildi (ham hour string'i zaten aynı değeri veriyordu, kardeş
-- dosyada doğrulandı — bu sadece bir değer değişikliği değil, tutarlılık).
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(matchedBids AS DOUBLE) AS matched_bids_mwh,
  CAST(matchedOffers AS DOUBLE) AS matched_offers_mwh
FROM {{ source('silver', 'dam_clearing') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul')
    ORDER BY s.date DESC
  ) = 1
