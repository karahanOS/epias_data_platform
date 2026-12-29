-- Grouped by delivery hour, GİP prices track PTF closely (0.97). Grouped by trade
-- hour, as before the fix, the correlation was 0.67.
SELECT
  CORR(gip_vwap_try, gop_ptf_try) AS price_correlation
FROM {{ ref('mart_cross_market_spread') }}
HAVING
  CORR(gip_vwap_try, gop_ptf_try) < 0.9
