{{ config(materialized='table') }}

SELECT
  CAST(CAST(CAST(id AS DOUBLE) AS BIGINT) AS TEXT) AS id, -- Silver id is DOUBLE in older files; avoid "123.0"
  -- Önce TIMESTAMP, sonra DATE
  CAST(CAST(caseStartDate AS TIMESTAMPTZ) AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(caseStartDate AS TIMESTAMPTZ) AS start_time,
  CAST(caseEndDate AS TIMESTAMPTZ) AS end_time,
  CAST(orgName AS TEXT) AS company_name,
  CAST(powerPlantName AS TEXT) AS plant_name,
  CAST(operatorPower AS DOUBLE) AS installed_capacity_mwh,
  -- capacityAtCaseTime is what the plant can STILL produce, so the outage is the rest
  GREATEST(CAST(operatorPower AS DOUBLE) - CAST(capacityAtCaseTime AS DOUBLE), 0) AS outage_capacity_mwh,
  CAST(reason AS TEXT) AS outage_reason
FROM {{ source('silver', 'outages') }} AS s
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY CAST(s.id AS BIGINT)
    ORDER BY CAST(s.caseStartDate AS TIMESTAMPTZ) DESC
  ) = 1
