{{ config(materialized='table') }}

WITH raw_participants AS (
  SELECT
    *
  FROM {{ source('silver', 'participants') }}
)
SELECT
  CAST(id AS BIGINT) AS organization_id,
  CAST(orgName AS TEXT) AS organization_name,
  CAST(orgCode AS TEXT) AS organization_code,
  CAST(eicCode AS TEXT) AS eic_code,
  CAST(legalStatus AS TEXT) AS legal_status
FROM raw_participants
QUALIFY
  ROW_NUMBER() OVER (PARTITION BY CAST(id AS BIGINT) ORDER BY id NULLS FIRST) = 1
