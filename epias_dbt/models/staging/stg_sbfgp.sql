{{ config(materialized='table') }}

-- SBFGP kaynağı aslında KUDÜP'tür (Kesinleştirilmiş Uzlaştırma Dönemi Üretim
-- Planı), KGÜP değil — EPİAŞ'ın kendi başlığı "5.83. Kesinleştirilmiş Uzlaştırma
-- Dönemi Üretim Planı (KUDÜP) Listeleme Servisi" (bkz.
-- plans/07-company-level-market-activity-kgup.md). Model/kaynak tablo adı
-- (stg_sbfgp / silver.sbfgp) değiştirilmedi — sadece bu yorum ve get_sbfgp()'nin
-- docstring'i düzeltildi.
-- GİP kapanışından sonra DUY 69. madde kapsamında güncellenen nihai plandır.
-- stg_dpp (gerçek KGÜP) ile farkı → intraday revizyon miktarı
-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
SELECT
  CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(toplam AS DOUBLE) AS total_kgup_mwh,
  CAST(dogalgaz AS DOUBLE) AS natural_gas_mwh,
  CAST(ruzgar AS DOUBLE) AS wind_mwh,
  CAST(linyit AS DOUBLE) AS lignite_mwh,
  CAST(tasKomur AS DOUBLE) AS hard_coal_mwh,
  CAST(ithalKomur AS DOUBLE) AS imported_coal_mwh,
  CAST(fuelOil AS DOUBLE) AS fueloil_mwh,
  CAST(jeotermal AS DOUBLE) AS geothermal_mwh,
  CAST(barajli AS DOUBLE) AS dam_hydro_mwh,
  CAST(nafta AS DOUBLE) AS naphtha_mwh,
  CAST(biokutle AS DOUBLE) AS biomass_mwh,
  CAST(akarsu AS DOUBLE) AS river_hydro_mwh,
  CAST(gunes AS DOUBLE) AS solar_mwh,
  CAST(diger AS DOUBLE) AS other_mwh
FROM {{ source('silver', 'sbfgp') }}
