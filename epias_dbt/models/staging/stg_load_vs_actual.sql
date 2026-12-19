{{ config(materialized='table') }}

-- 💡 "00:00" metninin ilk 2 karakterini (00) alıp INT64'e çeviriyoruz!
SELECT
  CAST(t.date AS DATE) AS date,
  CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(t.consumption AS DOUBLE) AS actual_consumption
FROM {{ source('silver', 'consumption') }} AS t
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(t.date AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT)
    ORDER BY t.date DESC
  ) = 1
