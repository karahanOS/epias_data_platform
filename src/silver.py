"""
silver.py — Bronze → Silver with DuckDB (replaces spark_jobs/ + Dataproc Serverless).

One spec per source instead of one PySpark class per source; behaviour matches
spark_jobs/spark_utils.py BaseEpiasSparkJob:
  - read  <lake>/bronze/<source>/<ds>.parquet   (backfill: backfill_*.parquet)
  - flatten a nested `body` / `items` payload
  - parse timestamp columns to TIMESTAMPTZ (UTC), TRY_CAST numerics (Spark's
    non-ANSI cast turns bad values into NULL, TRY_CAST does the same)
  - year/month/day from ds (backfill: from the row's own date)
  - drop duplicates on the primary keys, add _record_hash
  - replace only the year=/month=/day= partitions being written

Usage:
    python silver.py <ds> --sources=smf,pricing [--backfill]
"""
from __future__ import annotations

import logging
import os
import shutil
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", "/opt/airflow/lake"))
logger = logging.getLogger("silver")

ALL = "*"  # double = (ALL, {except...}) → cast every other column to DOUBLE

# pk: dedup keys | double/long: casts | rename: before casts | ts: timestamp cols
# no_ts: source has no date column to parse | offset_days: partition = ds + n
SOURCES: dict[str, dict] = {
    "smf":                 dict(pk=["date"], double=["systemMarginalPrice"]),
    "aic":                 dict(pk=["date"], double=(ALL, {"date"})),
    "idm_transactions":    dict(pk=["date", "contractName", "id"], double=["price", "quantity"]),
    "weather":             dict(pk=["date", "city"], rename={"datetime": "date"},
                                double=["temperature_2m", "wind_speed_10m", "shortwave_radiation", "relative_humidity_2m"]),
    "order_up":            dict(pk=["date", "hour"], long=["organizationId"],
                                double=["upRegulationZeroCodedOfferPrice", "upRegulationDeliveredAmount",
                                        "upRegulationActivatedAmount", "upRegulationOneCoded"]),
    "order_down":          dict(pk=["date", "hour"], long=["organizationId"],
                                double=["downRegulationZeroCodedBidPrice", "downRegulationDeliveredAmount",
                                        "downRegulationActivatedAmount", "downRegulationOneCoded"]),
    "outages":             dict(pk=["id"], ts=["date", "startDate", "endDate"],
                                double=["installedCapacity", "availableCapacity", "outageCapacity"],
                                long=["id", "uevcbId", "organizationId"]),
    "consumption":         dict(pk=["date", "hour"], rename={"actualConsumption": "consumption"}, double=["consumption"]),
    "dam_clearing":        dict(pk=["date"], double=["matchedBidsQuantity", "matchedOffersQuantity",
                                                     "blockBidQuantity", "blockOfferQuantity"]),
    "dam_clearing_by_org": dict(pk=["date", "hour", "organizationId"],
                                double=(ALL, {"date", "hour", "organizationId", "organizationName"})),
    "dams":                dict(pk=["date", "basinName"], double=["activeVolume", "waterLevel", "totalCapacity"]),
    "dpp":                 dict(pk=["date", "time"], double=(ALL, {"date", "time", "organizationId", "uevcbId"}),
                                long=["organizationId", "uevcbId"]),
    "fx_rates":            dict(pk=["date"], ts=[], date_cols=["date"], double=["usdtry", "eurtry"],
                                boolean=["is_ffilled"], varchar=["source"], ensure=["eurtry"]),
    "gen_forecast":        dict(pk=["date"], double=(ALL, {"date"})),
    "generation":          dict(pk=["date"], double=["total", "naturalGas", "dammedHydro", "lignite", "river",
                                                     "importedCoal", "wind", "solar", "geothermal"]),
    "imbalance":           dict(pk=["date"], double=["generationTotal", "consumption", "imbalanceQuantity"],
                                varchar=["systemDirection"]),
    "injection":           dict(pk=["date", "hour"], double=["total"], long=["organizationId", "uevcbId"]),
    "interim_mcp":         dict(pk=["date", "hour"], double=["marketTradePrice"], offset_days=1),
    "kgup_bulk_by_org":    dict(pk=["date", "time", "orgId", "uevcbId"],
                                double=(ALL, {"date", "time", "orgId", "uevcbId", "uevcbName"})),
    "load_estimation":     dict(pk=["date"], double=["lep"]),
    "participants":        dict(pk=["id"], ts=[], long=["organizationId"]),
    "price_ind_bid":       dict(pk=["date"], double=["priceIndependentBidAmount"]),
    "pricing":             dict(pk=["date", "hour"], double=["marketTradePrice"]),
    "res_forecast":        dict(pk=["date"], double=(ALL, {"date"})),
    "sbfgp":               dict(pk=["date", "time"], double=(ALL, {"date", "time"})),
    "supply_demand":       dict(pk=["date", "price"], double=["demand", "supply", "price", "matchPrice"]),
    "system_direction":    dict(pk=["date", "hour"]),
    "uevcb_list":          dict(pk=["id"], ts=[], long=["id", "organizationId"]),
    "unlicensed":          dict(pk=["date"], double=["solar", "wind", "biogas", "biomass", "canalType", "river", "total"]),
}


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")  # Spark ran with spark.sql.session.timeZone=UTC
    return con


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _ts_expr(col: str, typ: str) -> str:
    if typ in ("BIGINT", "INTEGER", "HUGEINT"):  # pandas ns epoch read as int
        return f"to_timestamp({_q(col)} / 1e9)"
    return f"TRY_CAST({_q(col)} AS TIMESTAMPTZ)"


def _read_bronze(con, source: str, ds: str, backfill: bool) -> str | None:
    """Registers view `bronze` and returns its name, or None when there is nothing to read."""
    base = LAKE_ROOT / "bronze" / source
    if backfill:
        files = sorted(base.glob("backfill_*.parquet"))
    else:
        f = base / f"{ds}.parquet"
        files = [f] if f.exists() else []
    if not files:
        logger.warning("Bronze yok, atlanıyor: %s %s", source, ds)
        return None
    paths = ", ".join("'" + str(p).replace("\\", "/") + "'" for p in files)
    # union_by_name also promotes INT64/DOUBLE drift between chunks (Spark needed per-file casts)
    con.execute(f"CREATE OR REPLACE TEMP VIEW bronze_raw AS SELECT * FROM read_parquet([{paths}], union_by_name=true)")
    cols = [r[0] for r in con.execute("DESCRIBE bronze_raw").fetchall()]
    view = "bronze_raw"
    if "body" in cols:
        con.execute("CREATE OR REPLACE TEMP VIEW bronze_body AS SELECT body.* FROM bronze_raw")
        view = "bronze_body"
        cols = [r[0] for r in con.execute(f"DESCRIBE {view}").fetchall()]
    if "items" in cols:
        con.execute(f"CREATE OR REPLACE TEMP VIEW bronze_items AS SELECT d.* FROM (SELECT unnest(items) AS d FROM {view})")
        view = "bronze_items"
    return view


def transform_sql(con, source: str, view: str, ds: str, backfill: bool) -> str:
    spec = SOURCES[source]
    schema = {r[0]: r[1] for r in con.execute(f"DESCRIBE {view}").fetchall()}
    rename = spec.get("rename", {})

    double = spec.get("double", [])
    if isinstance(double, tuple):
        except_ = double[1]
        double = [rename.get(c, c) for c in schema if rename.get(c, c) not in except_]
    ts_cols = spec.get("ts", ["date"])
    if source == "outages" and "date" not in schema and "startDate" in schema:
        extra_date = "startDate"  # Spark job: date := parsed startDate
    else:
        extra_date = None

    select = []
    out_cols = []
    for col, typ in schema.items():
        name = rename.get(col, col)
        if name in ts_cols:
            e = _ts_expr(col, typ)
        elif name in spec.get("date_cols", []):
            e = f"TRY_CAST({_q(col)} AS DATE)"
        elif name in spec.get("long", []):
            e = f"TRY_CAST({_q(col)} AS BIGINT)"
        elif name in double:
            e = f"TRY_CAST({_q(col)} AS DOUBLE)"
        elif name in spec.get("boolean", []):
            e = f"TRY_CAST({_q(col)} AS BOOLEAN)"
        elif name in spec.get("varchar", []):
            e = f"CAST({_q(col)} AS VARCHAR)"
        else:
            e = _q(col)
        select.append(f"{e} AS {_q(name)}")
        out_cols.append(name)
    for name in spec.get("ensure", []):
        if name not in out_cols:
            select.append(f"CAST(NULL AS DOUBLE) AS {_q(name)}")
            out_cols.append(name)
    if extra_date:
        select.append(f"{_ts_expr(extra_date, schema[extra_date])} AS date")
        out_cols.append("date")

    date_col = next((c for c in ("date", "datetime", "time") if c in out_cols), None)
    if backfill and date_col:
        part = (f"strftime(CAST({_q(date_col)} AS DATE), '%Y') AS year, "
                f"strftime(CAST({_q(date_col)} AS DATE), '%m') AS month, "
                f"strftime(CAST({_q(date_col)} AS DATE), '%d') AS day")
    else:
        d = datetime.strptime(ds, "%Y-%m-%d") + timedelta(days=spec.get("offset_days", 0))
        part = f"'{d:%Y}' AS year, '{d:%m}' AS month, '{d:%d}' AS day"

    keys = [k for k in spec["pk"] if k in out_cols] or \
        [k for k in ("date", "datetime", "hour", "time", "id", "mcp") if k in out_cols] or out_cols
    all_cols = out_cols + ["year", "month", "day"]
    record_hash = "md5(concat_ws('||', " + ", ".join(f"coalesce(CAST({_q(c)} AS VARCHAR), '')" for c in all_cols) + "))"
    return f"""
        WITH t AS (SELECT {', '.join(select)}, {part} FROM {view}),
        d AS (SELECT * FROM t QUALIFY row_number() OVER (PARTITION BY {', '.join(map(_q, keys))}) = 1)
        SELECT *, {record_hash} AS _record_hash FROM d
    """


def write_partitions(con, source: str, sql: str) -> int:
    """Write to a temp dir, then swap in only the day partitions produced (DYNAMIC overwrite)."""
    out = LAKE_ROOT / "silver" / source
    tmp = out / f".tmp_{uuid.uuid4().hex}"
    tmp.mkdir(parents=True)
    try:
        n = con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
        if n == 0:
            return 0
        con.execute(f"COPY ({sql}) TO '{tmp.as_posix()}' (FORMAT parquet, PARTITION_BY (year, month, day))")
        for part in tmp.glob("year=*/month=*/day=*"):
            target = out / part.relative_to(tmp)
            target.parent.mkdir(parents=True, exist_ok=True)
            old = target.with_name(f".old_{uuid.uuid4().hex}_{target.name}")  # dot-prefix: not matched by day=* globs
            if target.exists():
                target.rename(old)
            part.rename(target)
            shutil.rmtree(old, ignore_errors=True)
        return n
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def run(source: str, ds: str, backfill: bool = False, con=None) -> int:
    con = con or connect()
    view = _read_bronze(con, source, ds, backfill)
    if view is None:
        return 0
    n = write_partitions(con, source, transform_sql(con, source, view, ds, backfill))
    logger.info("✅ %s %s: %d satır", source, ds, n)
    return n


def main(argv: list[str]) -> None:
    logging.basicConfig(level=logging.INFO)
    ds = next(a for a in argv[1:] if not a.startswith("--"))
    sources = next(a.split("=", 1)[1] for a in argv if a.startswith("--sources=")).split(",")
    backfill = "--backfill" in argv
    con = connect()
    failures = []
    for s in sources:
        try:
            run(s, ds, backfill, con)
        except Exception:
            logger.exception("❌ %s başarısız", s)
            failures.append(s)
    if failures:
        raise SystemExit(f"Silver başarısız: {failures}")


if __name__ == "__main__":
    main(sys.argv)
