{{ config(materialized='table') }}

-- Silver imbalance.date is a UTC TIMESTAMP (parse_epias_timestamp).
-- Convert to Turkish local date/hour to align with all other hourly staging models.
SELECT
  CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul') AS hour,
  CAST(generationTotal AS DOUBLE) AS total_generation_mwh,
  CAST(consumption AS DOUBLE) AS total_consumption_mwh,
  CAST(imbalanceQuantity AS DOUBLE) AS net_imbalance_mwh
FROM {{ source('silver', 'imbalance') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(s.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), EXTRACT(HOUR FROM CAST(s.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul')
    ORDER BY s.date DESC
  ) = 1
