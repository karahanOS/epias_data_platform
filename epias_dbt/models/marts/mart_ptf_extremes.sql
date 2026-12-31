{{ config(materialized='table') }}

-- PTF Tavan / Minimum Analizi
-- Her saati için PTF'nin nerede olduğunu ve o saatteki piyasa koşullarını birleştirir.
-- Tavan/minimum saatleri için driver analizi sağlar:
-- Tavan → residual yük yüksek + AIC düşük + sistem açık
-- Minimum → RES fazlası + sistem kapalı + YAT baskısı
WITH ptf_stats AS (
  -- Tüm dönem için PTF dağılım sınırları (p5 / p95)
  SELECT
    QUANTILE_DISC(
      ptf_try,
      [
        0,
        0.01,
        0.02,
        0.03,
        0.04,
        0.05,
        0.06,
        0.07,
        0.08,
        0.09,
        0.1,
        0.11,
        0.12,
        0.13,
        0.14,
        0.15,
        0.16,
        0.17,
        0.18,
        0.19,
        0.2,
        0.21,
        0.22,
        0.23,
        0.24,
        0.25,
        0.26,
        0.27,
        0.28,
        0.29,
        0.3,
        0.31,
        0.32,
        0.33,
        0.34,
        0.35,
        0.36,
        0.37,
        0.38,
        0.39,
        0.4,
        0.41,
        0.42,
        0.43,
        0.44,
        0.45,
        0.46,
        0.47,
        0.48,
        0.49,
        0.5,
        0.51,
        0.52,
        0.53,
        0.54,
        0.55,
        0.56,
        0.57,
        0.58,
        0.59,
        0.6,
        0.61,
        0.62,
        0.63,
        0.64,
        0.65,
        0.66,
        0.67,
        0.68,
        0.69,
        0.7,
        0.71,
        0.72,
        0.73,
        0.74,
        0.75,
        0.76,
        0.77,
        0.78,
        0.79,
        0.8,
        0.81,
        0.82,
        0.83,
        0.84,
        0.85,
        0.86,
        0.87,
        0.88,
        0.89,
        0.9,
        0.91,
        0.92,
        0.93,
        0.94,
        0.95,
        0.96,
        0.97,
        0.98,
        0.99,
        1
      ]
    )[6] AS p5_ptf,
    QUANTILE_DISC(
      ptf_try,
      [
        0,
        0.01,
        0.02,
        0.03,
        0.04,
        0.05,
        0.06,
        0.07,
        0.08,
        0.09,
        0.1,
        0.11,
        0.12,
        0.13,
        0.14,
        0.15,
        0.16,
        0.17,
        0.18,
        0.19,
        0.2,
        0.21,
        0.22,
        0.23,
        0.24,
        0.25,
        0.26,
        0.27,
        0.28,
        0.29,
        0.3,
        0.31,
        0.32,
        0.33,
        0.34,
        0.35,
        0.36,
        0.37,
        0.38,
        0.39,
        0.4,
        0.41,
        0.42,
        0.43,
        0.44,
        0.45,
        0.46,
        0.47,
        0.48,
        0.49,
        0.5,
        0.51,
        0.52,
        0.53,
        0.54,
        0.55,
        0.56,
        0.57,
        0.58,
        0.59,
        0.6,
        0.61,
        0.62,
        0.63,
        0.64,
        0.65,
        0.66,
        0.67,
        0.68,
        0.69,
        0.7,
        0.71,
        0.72,
        0.73,
        0.74,
        0.75,
        0.76,
        0.77,
        0.78,
        0.79,
        0.8,
        0.81,
        0.82,
        0.83,
        0.84,
        0.85,
        0.86,
        0.87,
        0.88,
        0.89,
        0.9,
        0.91,
        0.92,
        0.93,
        0.94,
        0.95,
        0.96,
        0.97,
        0.98,
        0.99,
        1
      ]
    )[96] AS p95_ptf,
    AVG(ptf_try) AS avg_ptf,
    STDDEV(ptf_try) AS std_ptf
  FROM {{ ref('stg_pricing') }}
), hourly AS (
  SELECT
    p.date,
    p.hour,
    p.ptf_try,
    s.smf_try,
    (
      s.smf_try - p.ptf_try
    ) AS smf_ptf_spread,
    l.forecasted_load_mwh,
    r.forecasted_res_mwh,
    (
      l.forecasted_load_mwh - r.forecasted_res_mwh
    ) AS residual_load_mwh,
    a.total_aic_mwh,
    CASE
      WHEN a.total_aic_mwh <> 0
      THEN (
        l.forecasted_load_mwh - r.forecasted_res_mwh
      ) / a.total_aic_mwh
      ELSE NULL
    -- Kapasite stres oranı: residual / AIC (1'e yaklaşırsa stres yüksek)
    END AS capacity_utilization_ratio,
    sd.system_direction,
    imb.net_imbalance_mwh
  FROM {{ ref('stg_pricing') }} AS p
  LEFT JOIN {{ ref('stg_smf') }} AS s
    ON p.date = s.date AND p.hour = s.hour
  LEFT JOIN {{ ref('stg_load_estimation') }} AS l
    ON p.date = l.date AND p.hour = l.hour
  LEFT JOIN {{ ref('stg_res_forecast') }} AS r
    ON p.date = r.date AND p.hour = r.hour
  LEFT JOIN {{ ref('stg_aic') }} AS a
    ON p.date = a.date AND p.hour = a.hour
  LEFT JOIN {{ ref('stg_system_direction') }} AS sd
    ON p.date = sd.date AND p.hour = sd.hour
  LEFT JOIN {{ ref('stg_imbalance') }} AS imb
    ON p.date = imb.date AND p.hour = imb.hour
)
SELECT
  h.*,
  st.p5_ptf,
  st.p95_ptf,
  st.avg_ptf,
  CASE
    WHEN h.ptf_try >= st.p95_ptf
    -- En pahalı %5
    THEN 'TAVAN'
    WHEN h.ptf_try <= st.p5_ptf
    -- En ucuz %5
    THEN 'MINIMUM'
    ELSE 'NORMAL'
  -- Saat kategorisi
  END AS ptf_category,
  CASE
    WHEN h.ptf_try >= st.p95_ptf AND h.capacity_utilization_ratio > 0.90
    THEN 'Kapasite_Stresi'
    WHEN h.ptf_try >= st.p95_ptf AND h.system_direction = 'ENERGY_DEFICIT'
    THEN 'Sistem_Acigi'
    WHEN h.ptf_try >= st.p95_ptf
    THEN 'Diger_Tavan'
    WHEN h.ptf_try <= st.p5_ptf AND h.residual_load_mwh < 0
    THEN 'RES_Fazlasi'
    WHEN h.ptf_try <= st.p5_ptf AND h.system_direction = 'ENERGY_SURPLUS'
    THEN 'Uretim_Fazlasi'
    WHEN h.ptf_try <= st.p5_ptf
    THEN 'Diger_Minimum'
    ELSE NULL
  -- Tavan için ana tetikleyici
  END AS extreme_driver
FROM hourly AS h
CROSS JOIN ptf_stats AS st
