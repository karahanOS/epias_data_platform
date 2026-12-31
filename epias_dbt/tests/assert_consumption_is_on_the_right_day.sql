-- stg_imbalance carries the same consumption figure from another endpoint. A date
-- shift in one of them shows up as a large average difference in the shifted hours.
SELECT
  hour,
  AVG(ABS(c.actual_consumption - i.total_consumption_mwh)) AS avg_difference_mwh
FROM {{ ref('stg_load_vs_actual') }} AS c
JOIN {{ ref('stg_imbalance') }} AS i USING (date, hour)
GROUP BY hour
HAVING AVG(ABS(c.actual_consumption - i.total_consumption_mwh)) > 100
