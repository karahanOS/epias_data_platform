{{ config(materialized='table') }}

WITH ptf AS (
  SELECT
    date,
    hour,
    ptf_try
  FROM {{ ref('stg_pricing') }}
), smf AS (
  SELECT
    date,
    hour,
    smf_try
  FROM {{ ref('stg_smf') }}
)
SELECT
  p.date,
  p.hour,
  p.ptf_try,
  s.smf_try,
  (
    p.ptf_try - s.smf_try
  ) AS price_spread_try
FROM ptf AS p
LEFT JOIN smf AS s
  ON p.date = s.date AND p.hour = s.hour
