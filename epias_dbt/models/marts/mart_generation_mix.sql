{{ config(materialized='table') }}

SELECT
  date,
  hour,
  total_generation_mwh AS total_generation,
  CASE
    WHEN NULLIF(total_generation_mwh, 0) <> 0
    THEN (
      -- barajlı hidrolik (~15-20% toplam)
      COALESCE(wind_generation_mwh, 0) + COALESCE(solar_generation_mwh, 0) + COALESCE(dam_generation_mwh, 0) + COALESCE(river_generation_mwh, 0) + COALESCE(geothermal_generation_mwh, 0) + COALESCE(biomass_generation_mwh, 0)
    ) / NULLIF(total_generation_mwh, 0)
    ELSE NULL
  -- ── YENİLENEBİLİR ────────────────────────────────────────────────────────
  -- Rüzgar + Güneş + Barajlı Hidrolik + Nehir Hidrolik + Jeotermal + Biyokütle
  -- (Önceki hata: yalnızca river eklenmişti, dam_generation_mwh eksikti)
  END AS renewable_ratio,
  CASE
    WHEN NULLIF(total_generation_mwh, 0) <> 0
    THEN (
      -- linyit (~20-25% toplam)
      -- ithal kömür
      -- taş kömür
      -- asfaltit kömür
      COALESCE(gas_generation_mwh, 0) + COALESCE(lignite_generation_mwh, 0) + COALESCE(imported_coal_generation_mwh, 0) + COALESCE(black_coal_generation_mwh, 0) + COALESCE(asphaltite_coal_generation_mwh, 0) + COALESCE(fueloil_generation_mwh, 0) + COALESCE(naphtha_generation_mwh, 0) + COALESCE(lng_generation_mwh, 0)
    ) / NULLIF(total_generation_mwh, 0)
    ELSE NULL
  -- ── FOSİL ────────────────────────────────────────────────────────────────
  -- Doğal gaz + Linyit + İthal kömür + Taş kömür + Asfaltit kömür + Fuel oil + Nafta + LNG
  -- (Önceki hata: yalnızca gas_generation_mwh hesaplanmıştı, kömür türleri eksikti)
  END AS fossil_ratio
FROM {{ ref('stg_generation') }}
