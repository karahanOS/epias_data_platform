"""
config.py — Merkezi depolama konfigürasyonu
============================================
Tüm src/ scriptleri bu modülü import eder.

  LAKE_ROOT   = Parquet lake (bronze/, silver/) + epias.duckdb + models/
                Docker/Airflow: /opt/airflow/lake (volume), yerel: C:/epias_lake
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb

LAKE_ROOT  : Path = Path(os.getenv("LAKE_ROOT", "/opt/airflow/lake"))
DUCKDB_PATH: Path = LAKE_ROOT / "epias.duckdb"   # dbt-duckdb writes the same file (epias_dbt/profiles.yml)
MODEL_DIR  : Path = LAKE_ROOT / "models"


def db(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Connection to the warehouse file. DuckDB allows one writer process at a
    time, so every Airflow task that opens it runs in the `duckdb` pool (1 slot)."""
    con = duckdb.connect(str(DUCKDB_PATH), read_only=read_only)
    con.execute("SET TimeZone = 'UTC'")
    return con
