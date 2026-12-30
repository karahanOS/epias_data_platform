-- At T-2h the newest published SMF is hour T-8, the newest consumption and
-- generation hour T-5 and the newest complete GİP trade hour T-3.
WITH smf AS (
  SELECT s.date + TO_HOURS(s.hour) AS ts, s.smf_try - p.ptf_try AS gap
  FROM {{ ref('stg_smf') }} AS s
  JOIN {{ ref('mart_ptf_realized') }} AS p USING (date, hour)
), cons AS (
  SELECT c.date + TO_HOURS(c.hour) AS ts, c.actual_consumption - l.forecasted_load_mwh AS surprise
  FROM {{ ref('stg_load_vs_actual') }} AS c
  JOIN {{ ref('stg_load_estimation') }} AS l USING (date, hour)
  WHERE c.actual_consumption > 0
), supply AS (
  SELECT g.date + TO_HOURS(g.hour) AS ts, g.wind_generation_mwh - d.wind_mwh AS wind
  FROM {{ ref('stg_generation') }} AS g
  JOIN {{ ref('stg_dpp') }} AS d USING (date, hour)
), gip AS (
  SELECT date, hour, SUM(price_try * quantity_mwh) / SUM(quantity_mwh) AS vwap,
    ARG_MAX(price_try, (traded_at, CAST(id AS BIGINT))) AS last_trade
  FROM {{ ref('stg_idm_transactions') }}
  WHERE
    NOT is_multi_hour_block
    AND DATE_DIFF('hour', trade_date + TO_HOURS(trade_hour), date + TO_HOURS(hour)) >= 3
    AND traded_at < date + TO_HOURS(hour) - INTERVAL '2' HOUR
  GROUP BY date, hour
)
SELECT m.date, m.hour
FROM {{ ref('mart_smf_market_signals') }} AS m
JOIN smf ON smf.ts = m.date + TO_HOURS(m.hour) - INTERVAL '8' HOUR
JOIN cons ON cons.ts = m.date + TO_HOURS(m.hour) - INTERVAL '5' HOUR
WHERE
  ABS(m.smf_ptf_gap_last - smf.gap) > 0.01
  OR ABS(m.load_surprise_last - cons.surprise) > 0.01
UNION ALL
SELECT m.date, m.hour
FROM {{ ref('mart_smf_market_signals') }} AS m
JOIN supply ON supply.ts = m.date + TO_HOURS(m.hour) - INTERVAL '5' HOUR
WHERE
  ABS(m.supply_gap_wind - supply.wind) > 0.01
UNION ALL
SELECT m.date, m.hour
FROM {{ ref('mart_smf_market_signals') }} AS m
JOIN {{ ref('mart_ptf_realized') }} AS p USING (date, hour)
LEFT JOIN gip AS g USING (date, hour)
WHERE
  (m.gip_ptf_gap IS NULL) <> (g.vwap IS NULL)
  OR ABS(m.gip_ptf_gap - (g.vwap - p.ptf_try)) > 0.01
  OR ABS(m.gip_last_trade_gap - (g.last_trade - p.ptf_try)) > 0.01
