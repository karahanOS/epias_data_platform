{{ config(materialized='table') }}

-- 2026-08-19 DÜZELTME: s.date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(bidVolume AS DOUBLE) AS price_independent_bid_mwh
FROM {{ source('silver', 'price_ind_bid') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT)
    ORDER BY s.date DESC
  ) = 1
