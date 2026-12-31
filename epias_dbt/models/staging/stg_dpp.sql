{{ config(materialized='table') }}

-- DPP kaynağı aslında KGÜP'tür (Kesinleşmiş Günlük Üretim Planı), BGÜP değil —
-- EPİAŞ'ın kendi başlığı "5.71. Kesinleşmiş Günlük Üretim Planı (KGÜP) Listeleme
-- Servisi" (bkz. plans/07-company-level-market-activity-kgup.md). Model adı
-- (stg_dpp) ve kaynak tablo adı (silver.dpp) API endpoint adını yansıtıyor,
-- değiştirilmedi — sadece bu yorum ve get_dpp()'nin docstring'i düzeltildi.
-- Uzlaştırma dönemine ait SONRAKİ katman (KUDÜP) için stg_sbfgp.sql kullanılmalıdır.
-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
WITH deduped AS (
  SELECT
    CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
    CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
    CAST(toplam AS DOUBLE) AS total_planned_mwh,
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
    CAST(diger AS DOUBLE) AS other_mwh,
    ROW_NUMBER() OVER (
      PARTITION BY CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT)
      ORDER BY year DESC, month DESC, day DESC -- the same hour can sit in two day files: the later fetch wins
    -- Cross-Hive-partition duplication (same class as stg_generation/stg_pricing etc.):
    -- raw `date` is a full UTC timestamp and `time` is the Turkish-local hour label,
    -- so the last few UTC hours of a day land in the NEXT day's local-hour partition
    -- too, duplicating (date,hour) 00/01/02 across two adjacent GCS partitions.
    ) AS rn
  FROM {{ source('silver', 'dpp') }}
)
SELECT
  *
  EXCLUDE (rn)
FROM deduped
WHERE
  rn = 1
