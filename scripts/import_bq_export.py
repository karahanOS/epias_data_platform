"""One-off migration: load the BigQuery tables that dbt cannot rebuild
(ML outputs written by src/smf_*.py) from the gcp_backup.py export into DuckDB.

usage: python scripts/import_bq_export.py <export_dir>/epias_gold <lake_root>/epias.duckdb
"""
import sys
from pathlib import Path

import duckdb

TABLES = ["gold_smf_predictions", "gold_smf_trading_backtest", "gold_smf_forward_snapshot",
          "gold_smf_forward_predictions", "gold_smf_forward_accuracy", "fuel_type_map"]

export, db = Path(sys.argv[1]), sys.argv[2]
con = duckdb.connect(db)
con.execute("SET TimeZone = 'UTC'")
for t in TABLES:
    files = (export / t).as_posix() + "/*.parquet"
    con.execute(f"CREATE OR REPLACE TABLE main.{t} AS SELECT * FROM read_parquet('{files}')")
    print(t, con.execute(f"SELECT count(*) FROM main.{t}").fetchone()[0])
