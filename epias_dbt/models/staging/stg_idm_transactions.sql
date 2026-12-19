{{ config(materialized='table') }}

-- (Was split into stg_idm_transactions_recent + an insert_overwrite model
-- 2026-08-15 only to stop BigQuery full-scanning Silver every hour; on DuckDB a
-- full rebuild over all of Silver takes seconds, so it is one model again.)

-- buyerOrganizationId / sellerOrganizationId were never real API fields — the
-- EPİAŞ transaction-history endpoint's actual response schema
-- (TransactionHistoryGipDataDto) only has contractName/date/hour/id/price/
-- quantity, confirmed 2026-08-09 against EPİAŞ's own live documentation while
-- researching ADR-0007 (plans/07-company-level-market-activity-kgup.md). GİP
-- has no organization-attributable endpoint at all (all 16 GİP-tagged
-- endpoints checked). Company-level market activity is now sourced from GÖP
-- instead — see mart_company_gop_activity.sql.
-- 2026-08-19 DÜZELTME: date UTC bir TIMESTAMP; Asia/Istanbul'a çevirmeden
-- çıplak CAST(... AS DATE) her günün ilk 3 TRT saatini yanlış tarihe
-- etiketliyordu (bkz. stg_pricing.sql'in aynı notu).
SELECT
  CAST(CAST(CAST(id AS DOUBLE) AS BIGINT) AS TEXT) AS id, -- Silver id is DOUBLE in older files; avoid "123.0"
  CAST(CAST(CAST(date AS TIMESTAMPTZ) AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE 'Asia/Istanbul' AS DATE) AS date,
  CAST(SUBSTRING(CAST(hour AS TEXT), 1, 2) AS BIGINT) AS hour,
  CAST(contractName AS TEXT) AS contract_name,
  CAST(price AS DOUBLE) AS price_try,
  CAST(quantity AS DOUBLE) AS quantity_mwh
FROM {{ source('silver', 'idm_transactions') }} AS s
QUALIFY
  ROW_NUMBER() OVER (PARTITION BY CAST(s.id AS BIGINT) ORDER BY s.date DESC) = 1
