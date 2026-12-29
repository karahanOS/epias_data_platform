-- SMF is published ~5 hours late. The 24h average must equal hours T-28..T-5.
WITH expected AS (
  SELECT
    date,
    hour,
    smf_rolling_avg_24h,
    AVG(smf_try) OVER (ORDER BY date, hour ROWS BETWEEN 28 PRECEDING AND 5 PRECEDING) AS honest_avg
  FROM {{ ref('mart_smf_lag_features') }}
)
SELECT
  *
FROM expected
WHERE
  ABS(smf_rolling_avg_24h - honest_avg) > 0.01
