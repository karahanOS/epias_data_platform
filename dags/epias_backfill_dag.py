"""
epias_backfill_dag.py — One-Time Historical Backfill DAG
=========================================================
Purpose  : Ingest EPIAS data from BACKFILL_START_DATE to today in weekly chunks.
           Run ONCE manually via Airflow UI (do not schedule).

Design   :
  - Processes data WEEK_CHUNK_DAYS days at a time to stay within API limits.
  - max_active_tasks=2 prevents parallel API hammering (EPIAS rate limit: 80 req/min).
  - Each chunk saves to Bronze (LAKE_ROOT/bronze) as parquet.
  - After all chunks complete, a single dbt run builds the full Gold layer.
  - Model training runs ONCE at the end on the full dataset.

Usage    :
  1. Set BACKFILL_START_DATE below (or as Airflow Variable).
  2. Trigger manually: Airflow UI → epias_historical_backfill → Trigger DAG
  3. After completion, disable this DAG — it is not meant to run again.
"""
from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from epias_sources import (
    EPIAS_SOURCES,
    DBT_EXCLUDE_PENDING_BACKFILL,
    LAKE_POOL,
    make_silver_task,
)

sys.path.insert(0, "/opt/airflow/src")
try:
    from epias_client import EPIASClient
    from config import write_bronze
except ImportError as exc:
    logging.error(f"Modül yükleme hatası: {exc}")

logger = logging.getLogger(__name__)

# ── BACKFILL PARAMETERS ───────────────────────────────────────────────────────
# Variable.get() must NOT be called at module scope — Airflow's scheduler may
# parse DAGs before the metadata DB is ready (startup race), causing
# OperationalError which marks the DAG as broken.
# Pattern: wrap in try/except; fall back to a safe default so the DAG always
# parses cleanly.  The actual runtime value comes from the Airflow Variable
# (set via UI or `airflow variables set backfill_start_date 2025-01-01`).
try:
    BACKFILL_START_DATE = Variable.get("backfill_start_date", default_var="2025-01-01")
except Exception:
    BACKFILL_START_DATE = "2025-01-01"   # safe parse-time fallback

# BACKFILL_END_DATE must be set to ONE DAY BEFORE the daily pipeline started running
# to avoid overlap: backfill uses mode=overwrite and would clobber daily Silver partitions
# that were already written — or worse, if changed back to append, create duplicates.
# Set via Airflow Variable: airflow variables set backfill_end_date 2026-06-03
try:
    BACKFILL_END_DATE = Variable.get("backfill_end_date")
except Exception:
    # Fallback: yesterday — safe default that never reaches today's daily partition
    BACKFILL_END_DATE = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
WEEK_CHUNK_DAYS     = 7      # Process 1 week at a time per task

# Per-source chunk-size override. Most EPIAS endpoints accept a real date
# range and a 7-day chunk safely returns the whole week. supply_demand is an
# exception: EPIASClient.get_supply_demand() only sends a single `date` field
# to the API (the endpoint doesn't support DateRangeRequest despite what the
# Swagger spec implies — see its docstring) and silently ignores end_date.
# A 7-day chunk therefore only ever returns chunk_start's data, discarding the
# other 6 days — this was found 2026-07-28 when a historical backfill left
# supply_demand's Silver table at ~90 distinct days out of ~575 possible days
# despite 77 "weekly" Bronze chunks having been fetched. Fetching 1 day at a
# time (575 tasks instead of 77) is the only way to actually get every day.
SOURCE_CHUNK_DAYS: dict[str, int] = {
    "supply_demand": 1,
}

# ── SOURCES TO BACKFILL ───────────────────────────────────────────────────────
# Only include sources where historical data is meaningful.
# Excluded: get_market_participants (static, no date), get_uevcb_list (slow bulk)
# v[3] = backfill_eligible; v[:3] = (method_name, bronze_path, allow_empty)
#
# Optional scoping: set an Airflow Variable to backfill only specific sources
# instead of the full set (useful for a source added later — e.g. "outages" — or
# a narrow gap-repair run for one source over a short date range set via
# backfill_start_date/backfill_end_date).
#   airflow variables set backfill_sources_filter "outages"
#   airflow variables set backfill_sources_filter "outages,load_estimation"
# Leave unset (default "") to backfill every eligible source, as before.
try:
    _sources_filter_raw = Variable.get("backfill_sources_filter", default_var="")
except Exception:
    _sources_filter_raw = ""
BACKFILL_SOURCES_FILTER = [s.strip() for s in _sources_filter_raw.split(",") if s.strip()]

BACKFILL_SOURCES = {
    k: v[:3] for k, v in EPIAS_SOURCES.items()
    if v[3] and (not BACKFILL_SOURCES_FILTER or k in BACKFILL_SOURCES_FILTER)
}

# ── CHUNK GENERATOR ───────────────────────────────────────────────────────────

def _generate_chunks(start: str, end: str, chunk_days: int) -> list[tuple[str, str]]:
    """Split a date range into (start, end) tuples of chunk_days each."""
    chunks = []
    current = datetime.strptime(start, "%Y-%m-%d")
    end_dt  = datetime.strptime(end,   "%Y-%m-%d")
    while current <= end_dt:
        chunk_end = min(current + timedelta(days=chunk_days - 1), end_dt)
        chunks.append((current.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
        current = chunk_end + timedelta(days=1)
    return chunks


# ── CALLABLE: BACKFILL ONE CHUNK FOR ONE SOURCE ───────────────────────────────

def backfill_chunk(method_name: str, bucket_path: str,
                   chunk_start: str, chunk_end: str,
                   allow_empty: bool = False, **context) -> None:
    """
    Fetch one week of data for one source and write it to Bronze.
    File path: LAKE_ROOT/bronze/<source>/backfill_<chunk_start>_<chunk_end>.parquet
    This avoids overwriting the daily files already written by the main pipeline.
    """
    import time
    client = EPIASClient()
    method = getattr(client, method_name)

    logger.info(f"Backfilling {method_name} | {chunk_start} → {chunk_end}")

    try:
        data = method(chunk_start, chunk_end)
    except Exception as exc:
        if allow_empty:
            logger.warning(f"Skipping {method_name} ({chunk_start}→{chunk_end}): {exc}")
            return
        raise

    if not data:
        if allow_empty:
            logger.warning(f"Empty response for {method_name} ({chunk_start}→{chunk_end}) — skipping.")
            return
        raise ValueError(f"No data returned for {method_name} ({chunk_start}→{chunk_end})")

    # One parquet per chunk — never overwrites daily operational files (ints -> float64 inside)
    path = write_bronze(data, f"{bucket_path}/backfill_{chunk_start}_{chunk_end}.parquet")
    logger.info(f"✅ Written {len(data):,} rows → {path}")

    # Polite delay between chunks to respect EPIAS rate limit (80 req/min)
    time.sleep(1)


def backfill_weather_chunk(chunk_start: str, chunk_end: str, **context) -> None:
    """
    Fetch historical weather data for all 4 cities and write it to Bronze.
    Uses open-meteo archive API — no rate limit, no auth required.
    Saved per-city so stg_weather (unique_key=[date, hour, city_name]) can ingest correctly.
    """
    try:
        from weather_client import WeatherClient, CITIES
    except ImportError as exc:
        logger.error(f"WeatherClient import failed: {exc}")
        return

    client = WeatherClient()
    all_rows = []

    for city_name in CITIES:
        try:
            df = client.get_weather_for_city(city_name, chunk_start, chunk_end)
            # Rename to match silver schema
            df = df.rename(columns={
                "datetime":           "date",
                "city":               "city",
                "temperature_2m":     "temperature_2m",
                "wind_speed_10m":     "wind_speed_10m",
                "shortwave_radiation":"shortwave_radiation",
                "relative_humidity_2m":"relative_humidity_2m",
            })
            all_rows.append(df)
            logger.info(f"✅ Weather {city_name} | {chunk_start}→{chunk_end} | {len(df)} rows")
        except Exception as exc:
            logger.warning(f"Weather {city_name} ({chunk_start}→{chunk_end}) skipped: {exc}")

    if not all_rows:
        logger.warning(f"No weather data for {chunk_start}→{chunk_end}")
        return

    combined = pd.concat(all_rows, ignore_index=True)
    path = write_bronze(combined, f"bronze/weather/backfill_{chunk_start}_{chunk_end}.parquet")
    logger.info(f"✅ Written {len(combined):,} weather rows → {path}")


# ── DAG DEFINITION ────────────────────────────────────────────────────────────

default_args = {
    "owner":       "epias_team",
    "retries":     3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="epias_historical_backfill",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,   # MANUAL TRIGGER ONLY — never scheduled
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,        # 2 Bronze API calls + 2 Spark Silver jobs in parallel
    tags=["epias", "backfill", "one-time"],
) as dag:

    chunks = _generate_chunks(BACKFILL_START_DATE, BACKFILL_END_DATE, WEEK_CHUNK_DAYS)
    logger.info(
        f"Backfill plan: {len(chunks)} weekly chunks × {len(BACKFILL_SOURCES)} sources "
        f"= {len(chunks) * len(BACKFILL_SOURCES)} Bronze tasks"
    )

    # =========================================================================
    # PHASE 1 — BRONZE: Fetch all weekly chunks from EPIAS API → Bronze
    # Per-source chunks run sequentially; sources run in parallel (throttled)
    # =========================================================================
    bronze_last_tasks: dict[str, PythonOperator] = {}

    for source_key, (method_name, bucket_path, allow_empty) in BACKFILL_SOURCES.items():
        prev_task = None
        source_chunk_days = SOURCE_CHUNK_DAYS.get(source_key, WEEK_CHUNK_DAYS)
        source_chunks = (
            chunks if source_chunk_days == WEEK_CHUNK_DAYS
            else _generate_chunks(BACKFILL_START_DATE, BACKFILL_END_DATE, source_chunk_days)
        )

        for chunk_start, chunk_end in source_chunks:
            task = PythonOperator(
                task_id=f"bronze_{source_key}_{chunk_start}",
                python_callable=backfill_chunk,
                op_kwargs={
                    "method_name":  method_name,
                    "bucket_path":  bucket_path,
                    "chunk_start":  chunk_start,
                    "chunk_end":    chunk_end,
                    "allow_empty":  allow_empty,
                },
            )
            if prev_task is not None:
                prev_task >> task
            prev_task = task

        bronze_last_tasks[source_key] = prev_task   # last chunk task per source

    # =========================================================================
    # PHASE 2b — WEATHER BACKFILL BRONZE: open-meteo archive (no EPIAS rate limit)
    # Runs in parallel with EPIAS bronze chunks. Each chunk is independent.
    # Skipped when backfill_sources_filter is set to something that doesn't
    # include "weather" — avoids re-running an already-complete weather
    # backfill just because another source (e.g. outages) is being targeted.
    # =========================================================================
    weather_last_task = None
    _run_weather = not BACKFILL_SOURCES_FILTER or "weather" in BACKFILL_SOURCES_FILTER
    if _run_weather:
        for chunk_start, chunk_end in chunks:
            wt = PythonOperator(
                task_id=f"bronze_weather_{chunk_start}",
                python_callable=backfill_weather_chunk,
                op_kwargs={"chunk_start": chunk_start, "chunk_end": chunk_end},
            )
            if weather_last_task is not None:
                weather_last_task >> wt
            weather_last_task = wt

    # =========================================================================
    # PHASE 2 — SILVER: one DuckDB pass over every source's backfill_*.parquet;
    # --backfill partitions rows by their own date and overwrites those days.
    # =========================================================================
    bronze_dep_tasks = dict(bronze_last_tasks)
    all_backfill_keys = list(BACKFILL_SOURCES.keys())
    if _run_weather:
        bronze_dep_tasks["weather"] = weather_last_task
        all_backfill_keys.append("weather")

    silver_backfill = make_silver_task("silver_backfill", all_backfill_keys, "1970-01-01", backfill=True)
    for t in bronze_dep_tasks.values():
        t >> silver_backfill

    # =========================================================================
    # PHASE 3 — GOLD: dbt rebuild (every model is a full table rebuild on DuckDB)
    # =========================================================================
    _excl_list  = " ".join(DBT_EXCLUDE_PENDING_BACKFILL)
    run_dbt_backfill = BashOperator(
        task_id="run_dbt",
        bash_command=f"cd /opt/airflow/epias_dbt && dbt run --profiles-dir . --exclude {_excl_list}",
        pool=LAKE_POOL,
    )

    silver_backfill >> run_dbt_backfill
