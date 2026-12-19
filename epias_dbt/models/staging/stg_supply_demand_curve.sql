{{ config(materialized='table') }}

-- Silver supply_demand.date is a full UTC TIMESTAMP with per-hour granularity
-- (many price/supply/demand points per hour, not just one) -- the original
-- CAST(date AS DATE) discarded the hour entirely, which both let its own
-- (date, price) grain collide across different hours of the same day, and
-- made mart_merit_order's JOIN to stg_pricing on `date` alone fan out every
-- price point against all 24 hours of that day's pricing (the ~1.3M-row
-- mart_merit_order size). Fixed by extracting hour like every other hourly
-- staging model.
WITH source AS (
  SELECT
    *
  FROM {{ source('silver', 'supply_demand') }}
)
SELECT
  CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM CAST(date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(price AS DOUBLE) AS bid_offer_price_try,
  CAST(supply AS DOUBLE) AS cumulative_supply_mwh,
  CAST(demand AS DOUBLE) AS cumulative_demand_mwh
FROM source
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM CAST(date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul'), CAST(CAST(price AS DOUBLE) AS TEXT)
    ORDER BY CAST(date AS TIMESTAMPTZ) DESC
  ) = 1
