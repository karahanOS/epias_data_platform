{{ config(materialized='table') }}

-- Silver order_up is company-level (one row per organizationId per hour).
-- SUM aggregates all companies to system-level totals per (date, hour).
-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
SELECT
  CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT) AS hour,
  SUM(CAST(upRegulationZeroCoded AS DOUBLE)) AS up_regulation_zero_mwh,
  SUM(CAST(upRegulationOneCoded AS DOUBLE)) AS up_regulation_one_mwh,
  SUM(CAST(upRegulationTwoCoded AS DOUBLE)) AS up_regulation_two_mwh,
  SUM(CAST(upRegulationDelivered AS DOUBLE)) AS up_regulation_delivered_mwh,
  SUM(CAST(net AS DOUBLE)) AS net_mwh
FROM {{ source('silver', 'order_up') }}
GROUP BY
  1,
  2
