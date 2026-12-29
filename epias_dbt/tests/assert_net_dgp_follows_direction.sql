-- YAT volumes are negative, so net = yal + yat. If the sign breaks again, the
-- surplus-hour average turns positive (it was +1,858 MWh before the fix).
SELECT
  system_direction,
  AVG(net_dgp_mwh) AS avg_net
FROM {{ ref('mart_cross_market_spread') }}
WHERE
  system_direction IN ('ENERGY_DEFICIT', 'ENERGY_SURPLUS')
GROUP BY
  1
HAVING
  (system_direction = 'ENERGY_DEFICIT') <> (AVG(net_dgp_mwh) > 0)
