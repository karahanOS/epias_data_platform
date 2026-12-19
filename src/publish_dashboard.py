"""
Publish what dashboard.py reads as one Parquet file per table (+ the SHAP CSVs)
to DASHBOARD_DATA — r2://<bucket>/<prefix> on the server, or a local folder.
dashboard.py globs <DASHBOARD_DATA>/*.parquet into an in-memory DuckDB.

R2 credentials (only for r2:// targets): R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY.

    python src/publish_dashboard.py            # target from DASHBOARD_DATA
    python src/publish_dashboard.py C:/tmp/dash
"""
import logging
import os
import sys
from pathlib import Path

from config import MODEL_DIR, db

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Every table dashboard.py's tbl() names. Missing ones (e.g. before the first
# inference run) are skipped; the dashboard shows its "no data yet" message.
TABLES = [
    "gold_smf_forward_predictions", "gold_smf_forward_snapshot", "gold_smf_predictions",
    "gold_smf_trading_backtest", "mart_company_gop_activity", "mart_company_production_activity",
    "mart_cross_market_spread", "mart_forecast_error", "mart_forecasted_residual_load",
    "mart_generation_mix", "mart_gip_company_activity", "mart_gip_hourly_reference",
    "mart_gold_monthly_executive_metrics", "mart_gop_volume_analysis", "mart_hydro_risk",
    "mart_merit_order", "mart_price_analysis", "mart_production_plan", "mart_ptf_drivers",
    "mart_ptf_extremes", "mart_ptf_realized", "mart_renawable_impact", "mart_renewable_deep",
    "mart_shift_optimizer", "mart_smf_lag_features", "mart_smf_realized",
    "mart_supply_shock_index", "mart_unlicensed_impact", "stg_price_ind_bid", "stg_smf",
    "stg_system_direction", "stg_weather",
]
CSVS = ["smf_direction_importance", "smf_price_importance"]  # written by smf_trainer.py


def publish(target: str) -> int:
    target = target.rstrip("/")
    with db(read_only=True) as con:
        if target.startswith("r2://"):
            con.execute("CREATE SECRET (TYPE r2, KEY_ID ?, SECRET ?, ACCOUNT_ID ?)",
                        [os.environ["R2_ACCESS_KEY_ID"], os.environ["R2_SECRET_ACCESS_KEY"],
                         os.environ["R2_ACCOUNT_ID"]])
        else:
            Path(target).mkdir(parents=True, exist_ok=True)
        existing = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        sources = {t: t for t in TABLES if t in existing}
        sources |= {c: f"read_csv('{MODEL_DIR / c}.csv')" for c in CSVS if (MODEL_DIR / f"{c}.csv").exists()}
        for name in sorted(set(TABLES) - existing):
            logger.warning("skip %s: not built yet", name)
        for name, src in sources.items():
            con.execute(f"COPY (FROM {src}) TO '{target}/{name}.parquet' (FORMAT parquet, COMPRESSION zstd)")
    logger.info("published %d tables -> %s", len(sources), target)
    return len(sources)


if __name__ == "__main__":
    publish(sys.argv[1] if len(sys.argv) > 1 else os.environ["DASHBOARD_DATA"])
