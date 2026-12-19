"""
config.py — Merkezi depolama konfigürasyonu
============================================
Tüm src/ scriptleri bu modülü import eder.

  LAKE_ROOT   = Parquet lake (bronze/, silver/) + epias.duckdb + models/
                Docker/Airflow: /opt/airflow/lake (volume), yerel: C:/epias_lake
"""
from __future__ import annotations

import os
import time
from pathlib import Path

import duckdb

LAKE_ROOT  : Path = Path(os.getenv("LAKE_ROOT", "/opt/airflow/lake"))
DUCKDB_PATH: Path = LAKE_ROOT / "epias.duckdb"   # dbt-duckdb writes the same file (epias_dbt/profiles.yml)
MODEL_DIR  : Path = LAKE_ROOT / "models"


def db(read_only: bool = False, wait_s: int = 600) -> duckdb.DuckDBPyConnection:
    """Connection to the warehouse file. DuckDB allows one process to hold it
    read-write, so every Airflow task that WRITES runs in the `lake` pool (1 slot,
    see dags/epias_sources.py); readers outside the pool (weekly training,
    freshness check) wait here up to wait_s for the lock instead of failing."""
    deadline = time.monotonic() + wait_s
    while True:
        try:
            con = duckdb.connect(str(DUCKDB_PATH), read_only=read_only)
            break
        except duckdb.IOException as e:
            if "lock" not in str(e).lower() or time.monotonic() > deadline:
                raise
            time.sleep(5)
    con.execute("SET TimeZone = 'UTC'")
    return con


def bronze_frame(data):
    """API rows (a list, or a list of per-chunk lists) -> Bronze DataFrame.
    Integer columns become float64 so a column whose values happen to be round all
    day (e.g. downRegulationOneCoded = 0/1) keeps one physical type across files."""
    import pandas as pd
    if isinstance(data, pd.DataFrame):
        df = data
    else:
        if data and isinstance(data[0], list):
            data = [row for chunk in data for row in chunk]
        df = pd.DataFrame(data)
    int_cols = df.select_dtypes(include=["int32", "int64"]).columns.tolist()
    if int_cols:
        df[int_cols] = df[int_cols].astype("float64")
    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].astype(str)
    return df


def write_bronze(data, rel_path: str) -> Path:
    """Write API rows / a DataFrame as Bronze parquet under LAKE_ROOT
    (e.g. "bronze/smf/2026-01-01.parquet"). Temp name + rename, so a crash
    mid-write never leaves a truncated file for Silver to read."""
    path = LAKE_ROOT / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")  # dot-prefix: not matched by Silver's globs
    bronze_frame(data).to_parquet(tmp, index=False)
    os.replace(tmp, path)
    return path
