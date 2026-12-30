"""
Fill missing days after downtime (laptop/server was off).

Runs the daily DAG's own fetch functions once per missing day, so Bronze/Silver end up
exactly as if the pipeline had run. Prefer this over epias_historical_backfill for recent
gaps: that DAG replays every old backfill_*.parquet over newer daily Silver partitions.

Existing days are skipped; --refetch redoes them but never replaces a day with fewer rows.
Not covered: participants (no history), dam_clearing_by_org (~20 min/day, own DAG), fx_rates
(scripts/backfill_fx_rates.py). Run dbt (epias_daily_pipeline) afterwards.

    docker exec -i airflow-scheduler python - 2026-09-11 2026-12-26 < scripts/fill_gap.py
"""
import argparse
import logging
import sys
import time
from datetime import datetime, timedelta

# kgup_bulk_by_org: EPIAS answers 403 to its 1000-id dpp-bulk batches (2026-12-27) and the
# client skips refused batches, so a "filled" day would silently be partial.
SKIP = {"participants", "kgup_bulk_by_org"}
PAUSE_S = 1.0  # EPIAS allows 80 requests/min, shared with the hourly DAG


def fill_day(source, path, ds, fetch, lake_root, write_bronze, run_silver, count_rows, refetch=False):
    """Returns 'exists' | 'empty' | 'kept' | 'filled'."""
    file = lake_root / path / f"{ds}.parquet"
    if file.exists() and not refetch:
        return "exists"
    rows = fetch(ds)
    if not rows:
        return "empty"
    if file.exists() and len(rows) < count_rows(file):
        return "kept"
    write_bronze(rows, f"{path}/{ds}.parquet")
    run_silver(source, ds)
    return "filled"


def with_retry(fetch, ds, tries=4, wait_s=61):
    """The client raises on HTTP 429 at once; wait out the one-minute window."""
    for attempt in range(tries):
        try:
            return fetch(ds)
        except Exception:
            if attempt == tries - 1:
                raise
            time.sleep(wait_s)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("start")
    p.add_argument("end")
    p.add_argument("--sources", help="comma list; default: every daily source")
    p.add_argument("--refetch", action="store_true")
    a = p.parse_args()

    sys.path.insert(0, "/opt/airflow/dags")
    import pyarrow.parquet as pq
    import silver
    from config import LAKE_ROOT, write_bronze
    from epias_dag import get_epias_data_callable, get_temperature_forecast_callable, get_weather_data_callable
    from epias_sources import EPIAS_SOURCES

    logging.disable(logging.WARNING)
    fetchers = {k: (v[1], lambda ds, m=v[0]: get_epias_data_callable(m, ds=ds))
                for k, v in EPIAS_SOURCES.items() if v[4] and k not in SKIP}
    fetchers["weather"] = ("bronze/weather", lambda ds: get_weather_data_callable(ds=ds))
    fetchers["temperature_forecast"] = ("bronze/temperature_forecast", lambda ds: get_temperature_forecast_callable(ds=ds))
    wanted = a.sources.split(",") if a.sources else list(fetchers)

    first, last = (datetime.strptime(d, "%Y-%m-%d") for d in (a.start, a.end))
    days = [(first + timedelta(days=i)).strftime("%Y-%m-%d") for i in range((last - first).days + 1)]
    con, failed = silver.connect(), []
    for source in wanted:
        path, fetch = fetchers[source]
        counts, t0 = {}, time.time()
        for ds in days:
            try:
                r = fill_day(source, path, ds, lambda d: with_retry(fetch, d), LAKE_ROOT, write_bronze,
                             lambda s, d: silver.run(s, d, con=con),
                             lambda f: pq.read_metadata(f).num_rows, a.refetch)
            except Exception as exc:
                r = "failed"
                failed.append(f"{source} {ds}: {str(exc)[:150]}")
            counts[r] = counts.get(r, 0) + 1
            if r != "exists":
                time.sleep(PAUSE_S)
        print(f"{source}: {counts} in {time.time() - t0:.0f}s", flush=True)
    if failed:
        raise SystemExit("FAILED:\n" + "\n".join(failed))


if __name__ == "__main__":
    main()
