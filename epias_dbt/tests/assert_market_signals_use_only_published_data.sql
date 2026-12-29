-- At T-2h the newest published SMF is hour T-8, the newest consumption hour T-4 and
-- the newest complete GİP trade hour T-4.
WITH smf AS (
  SELECT s.date + TO_HOURS(s.hour) AS ts, s.smf_try - p.ptf_try AS gap
  FROM {{ ref('stg_smf') }} AS s
  JOIN {{ ref('mart_ptf_realized') }} AS p USING (date, hour)
), cons AS (
  SELECT c.date + TO_HOURS(c.hour) AS ts, c.actual_consumption - l.forecasted_load_mwh AS surprise
  FROM {{ ref('stg_load_vs_actual') }} AS c
  JOIN {{ ref('stg_load_estimation') }} AS l USING (date, hour)
  WHERE c.actual_consumption > 0
), gip AS (
  SELECT date, hour, SUM(price_try * quantity_mwh) / SUM(quantity_mwh) AS vwap
  FROM {{ ref('stg_idm_transactions') }}
  WHERE
    NOT is_multi_hour_block
    AND DATE_DIFF('hour', trade_date + TO_HOURS(trade_hour), date + TO_HOURS(hour)) >= 4
  GROUP BY date, hour
)
SELECT m.date, m.hour
FROM {{ ref('mart_smf_market_signals') }} AS m
JOIN smf ON smf.ts = m.date + TO_HOURS(m.hour) - INTERVAL '8' HOUR
JOIN cons ON cons.ts = m.date + TO_HOURS(m.hour) - INTERVAL '4' HOUR
WHERE
  ABS(m.smf_ptf_gap_last - smf.gap) > 0.01
  OR ABS(m.load_surprise_last - cons.surprise) > 0.01
UNION ALL
SELECT m.date, m.hour
FROM {{ ref('mart_smf_market_signals') }} AS m
JOIN {{ ref('mart_ptf_realized') }} AS p USING (date, hour)
LEFT JOIN gip AS g USING (date, hour)
WHERE
  (m.gip_ptf_gap IS NULL) <> (g.vwap IS NULL)
  OR ABS(m.gip_ptf_gap - (g.vwap - p.ptf_try)) > 0.01
