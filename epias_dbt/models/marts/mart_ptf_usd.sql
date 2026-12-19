{{ config(materialized='table') }}

-- ─────────────────────────────────────────────────────────────────────────────
-- mart_ptf_usd: PTF Dolar Cinsinden Normalize Fiyat
-- Kaynak: EPIAS /v1/markets/dam/data/mcp → mcpUsd alanı
-- stg_pricing.ptf_usd = EPIAS'ın o saatte kullandığı resmi kur
-- stg_pricing.ptf_eur = EUR karşılığı
-- TCMB kuruna gerek yok — EPIAS piyasa saatine ait USD değerini doğrudan verir.
-- Kullanım alanları:
-- 1. Enflasyon analizi — TL değer kaybından arındırılmış PTF karşılaştırması
-- 2. Uluslararası karşılaştırma — enerji raporlarında $/MWh standarttır
-- 3. Implicit kur çıkarımı — ptf_try / ptf_usd = EPIAS'ın kullandığı kur
-- ─────────────────────────────────────────────────────────────────────────────
SELECT
  date,
  hour,
  -- TL bazlı
  ptf_try,
  -- USD bazlı (EPIAS'tan direkt)
  ptf_usd,
  -- EUR bazlı
  ptf_eur,
  -- EPIAS'ın kullandığı implicit USD/TRY kuru
  CASE WHEN ptf_usd <> 0 THEN ptf_try / ptf_usd ELSE NULL END AS implicit_usdtry,
  -- Günlük ortalamalar
  AVG(ptf_try) OVER (PARTITION BY date) AS ptf_try_daily_avg,
  AVG(ptf_usd) OVER (PARTITION BY date) AS ptf_usd_daily_avg,
  -- Yıllık karşılaştırma için YYYY-MM granülü
  STRFTIME(CAST(date AS DATE), '%Y-%m') AS year_month
FROM {{ ref('stg_pricing') }}
WHERE
  NOT ptf_usd IS NULL
