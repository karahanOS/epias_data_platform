{{ config(materialized='table') }}

-- ─────────────────────────────────────────────────────────────────────────────
-- mart_price_analysis: Saatlik PTF / SMF fiyat analizi
-- Yeni kolonlar (Sprint A):
-- price_block              — Puant/Gündüz/Gece (EPİAŞ haftalık rapor segmentleri)
-- daily_ptf_range          — O günün MAX(PTF) − MIN(PTF) (pencere fonksiyonu)
-- deficit_settlement_price — açıkta kalan tarafın ödediği dengesizlik fiyatı (DUY m.110)
-- surplus_settlement_price — fazlada kalan tarafın aldığı fiyat; negatifse o da öder (DUY m.110)
-- cap_proximity_pct        — PTF / o günün GÖP tavanı × 100 (tavan yakınlık %)
-- is_zero_price            — PTF = 0 saati (güneş fazlası / düşük talep sinyali)
-- Tavan (TL/MWh): 4.500 (EPDK Karar 14459, 04.04.2026); 01.01.2027'den beri GÖP 7.500, DGP 6.000 (Karar 15201)
-- shortcut: 04.04.2026 öncesi hep 3.400 sayılır; Nisan 2025'ten eski günlerin tavan yakınlığı gerekirse tarihleri ekle
-- Blok tanımları (EPİAŞ): Gece 22–05, Gündüz 06–16, Puant 17–21
-- ─────────────────────────────────────────────────────────────────────────────
WITH base AS (
  SELECT
    p.date,
    p.hour,
    p.ptf_try,
    s.smf_try,
    (
      p.ptf_try - COALESCE(s.smf_try, p.ptf_try)
    ) AS price_spread,
    CASE
      WHEN EXTRACT(MONTH FROM p.date) IN (12, 1, 2)
      THEN 'Kış'
      WHEN EXTRACT(MONTH FROM p.date) IN (3, 4, 5)
      THEN 'İlkbahar'
      WHEN EXTRACT(MONTH FROM p.date) IN (6, 7, 8)
      THEN 'Yaz'
      ELSE 'Sonbahar'
    END AS season,
    CASE
      WHEN p.hour BETWEEN 17 AND 21
      THEN 'Puant'
      WHEN p.hour BETWEEN 6 AND 16
      THEN 'Gündüz'
      -- 0–5 ve 22–23
      ELSE 'Gece'
    -- EPİAŞ fiyat blokları (Türkiye yerel saati — UTC+3, DST yok)
    END AS price_block,
    -- Before 2026: +/- 3% in every hour. Same rule in src/settlement.py.
    ROUND(CASE
      WHEN p.date < DATE '2026-01-01' THEN GREATEST(p.ptf_try, s.smf_try) * 1.03
      -- m.110 tek tavandan söz eder; 2027'de iki tavan var, her fiyat kendi piyasasının tavanıyla karşılaştırılır
      WHEN p.ptf_try >= r.ptf_cap OR (s.smf_try = r.smf_cap AND s.smf_try >= p.ptf_try)
      THEN GREATEST(p.ptf_try, s.smf_try) * 1.05 * (1 + r.k)
      ELSE GREATEST(p.ptf_try, s.smf_try, r.v) * (1 + r.k)
    END, 4) AS deficit_settlement_price,
    ROUND(CASE
      WHEN p.date < DATE '2026-01-01' THEN LEAST(p.ptf_try, s.smf_try) * 0.97
      WHEN LEAST(p.ptf_try, s.smf_try) < r.v THEN -100 * (1 + r.l)
      ELSE LEAST(p.ptf_try, s.smf_try) * (1 - r.l)
    END, 4) AS surplus_settlement_price,
    ROUND(p.ptf_try / r.ptf_cap * 100.0, 2) AS cap_proximity_pct,
    (
      p.ptf_try = 0
    -- Sıfır fiyat saati (güneş fazlası / düşük talep sinyali)
    ) AS is_zero_price
  FROM {{ ref('stg_pricing') }} AS p
  LEFT JOIN {{ ref('stg_smf') }} AS s
    ON p.date = s.date AND p.hour = s.hour
  LEFT JOIN {{ ref('stg_system_direction') }} AS d
    ON p.date = d.date AND p.hour = d.hour
  CROSS JOIN LATERAL (
    SELECT
      CASE WHEN d.system_direction = 'ENERGY_DEFICIT' THEN 0.06 ELSE 0.03 END AS k,
      CASE WHEN d.system_direction = 'ENERGY_SURPLUS' THEN 0.06 ELSE 0.03 END AS l,
      CASE WHEN p.date < DATE '2026-11-01' THEN 150 ELSE 100 END AS v,
      CASE WHEN p.date < DATE '2026-04-04' THEN 3400 WHEN p.date < DATE '2027-01-01' THEN 4500 ELSE 7500 END AS ptf_cap,
      CASE WHEN p.date < DATE '2026-04-04' THEN 3400 WHEN p.date < DATE '2027-01-01' THEN 4500 ELSE 6000 END AS smf_cap
  ) AS r
)
SELECT
  b.*,
  ROUND(
    MAX(b.ptf_try) OVER (PARTITION BY b.date) - MIN(b.ptf_try) OVER (PARTITION BY b.date),
    4
  -- Günlük PTF aralığı (MAX − MIN pencere fonksiyonu)
  ) AS daily_ptf_range
FROM base AS b
