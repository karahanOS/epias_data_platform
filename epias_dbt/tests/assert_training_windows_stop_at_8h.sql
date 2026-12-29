-- 2 hours before delivery the newest published SMF is hour T-8. The 24h average must equal hours T-31..T-8.
WITH expected AS (
  SELECT
    date,
    hour,
    smf_rolling_avg_24h,
    AVG(smf_try) OVER (ORDER BY date, hour ROWS BETWEEN 31 PRECEDING AND 8 PRECEDING) AS honest_avg
  FROM {{ ref('mart_smf_lag_features') }}
)
SELECT
  *
FROM expected
WHERE
  ABS(smf_rolling_avg_24h - honest_avg) > 0.01
