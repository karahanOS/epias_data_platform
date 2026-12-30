{{ config(materialized='table') }}

-- 💡 "00:00" metninin ilk 2 karakterini (00) alıp INT64'e çeviriyoruz!
-- date is stored in UTC, time is the Turkey-time hour: without the conversion hours 00-02 land on the day before.
SELECT
  CAST(CAST(CAST(t.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(t.consumption AS DOUBLE) AS actual_consumption
FROM {{ source('silver', 'consumption') }} AS t
-- EPİAŞ fills an hour in steps, see stg_generation.sql
WHERE
  CAST(CAST(t.date AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul' AS TIMESTAMP) <= CAST(NOW() AT TIME ZONE 'Asia/Istanbul' AS TIMESTAMP) - INTERVAL '3' HOUR
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(CAST(CAST(t.date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE), CAST(SUBSTRING(CAST(time AS TEXT), 1, 2) AS BIGINT)
    ORDER BY year DESC, month DESC, day DESC -- the same hour can sit in two day files: the later fetch wins
  ) = 1
