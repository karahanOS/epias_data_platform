{{ config(materialized='table') }}

-- ADR-0007 Faz 2 (plans/07-company-level-market-activity-kgup.md): UEVÇB +
-- şirket bazlı KGÜP (Kesinleşmiş Günlük Üretim Planı). EPİAŞ'ın kendi resmi
-- başlığı "Uevçb Bazlı Toplu KGÜP Listeleme Servisi" (dpp-bulk endpoint'i) —
-- kod tabanında daha önce (get_dpp_bulk) "BGÜP" deniyordu, yanlıştı (bkz. ADR).
-- Şirket adı için stg_participants'a JOIN edilmeli (mart katmanında) —
-- burada sadece org_id + uevcb_name (santral adı) taşınıyor.
-- 2026-08-19 DÜZELTME: s.date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(orgId AS BIGINT) AS org_id,
  CAST(uevcbId AS BIGINT) AS uevcb_id,
  CAST(uevcbName AS TEXT) AS uevcb_name,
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
FROM {{ source('silver', 'kgup_bulk_by_org') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT), CAST(orgId AS BIGINT), CAST(uevcbId AS BIGINT)
    ORDER BY s.date DESC
  ) = 1
