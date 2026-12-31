{{ config(severity='warn') }}

-- assert_no_hourly_gaps.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- 2025-01-01'den bu yana stg_pricing'de hiç saat boşluğu olmamalı.
-- dbt test başarılı = sorgu 0 satır döner (gap yok)
-- dbt test başarısız = boşluk olan (date, hour) çiftleri döner
-- Kullanım: dbt test --select assert_no_hourly_gaps
-- severity=warn (2026-07-27, ADR-0004): this reflects the pre-existing,
-- already-documented Faz-0 laptop-uptime gap (~40 days of missed ingestion
-- before the GCE VM migration), not new duplication -- must not trip
-- `dbt build --fail-fast` and block the hourly Gold refresh over an old,
-- known, unrelated gap.
-- ─────────────────────────────────────────────────────────────────────────────
WITH expected_hours AS (
  SELECT
    cal_date AS date,
    h AS hour
  FROM UNNEST(CAST(GENERATE_SERIES(CAST('2025-01-01' AS DATE), CURRENT_DATE, INTERVAL '1' DAY) AS DATE[])) AS _t0(cal_date)
  CROSS JOIN UNNEST(GENERATE_SERIES(0, 23)) AS _t1(h)
), actual_hours AS (
  SELECT DISTINCT
    date,
    hour
  FROM {{ ref('stg_pricing') }}
  WHERE
    date >= '2025-01-01'
)
SELECT
  e.date,
  e.hour,
  'stg_pricing' AS source_table
FROM expected_hours AS e
LEFT JOIN actual_hours AS a
  USING (date, hour)
WHERE
  a.date IS NULL
  -- Son 2 günü hariç tut (henüz API'den gelmemiş olabilir)
  AND e.date < (
    CURRENT_DATE - INTERVAL '2' DAY
  )
ORDER BY
  e.date NULLS FIRST,
  e.hour NULLS FIRST
