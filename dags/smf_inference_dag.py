"""
smf_inference_dag.py — Hourly SMF Inference DAG
==================================================
Runs after every hourly dbt build. Loads pre-trained direction+price models from LAKE_ROOT/models, predicts
SMF (and system direction) for every newly-settled and genuinely-future hour,
writes results to DuckDB (gold_smf_predictions / gold_smf_forward_predictions).
No build, no forecast: a failed build sends its own email.

2026-08-21: added run_smf_trading_signal (ADR-08's smf_trading_signal.py),
chained after run_smf_inference. Found completely un-scheduled — a
manual-only script (`python src/smf_trading_signal.py`), apparently run
once when ADR-08 was built and never since, so gold_smf_trading_backtest
had gone 4 days stale before anyone noticed via the dashboard. It only
reads gold_smf_predictions/stg_smf/stg_pricing/mart_gip_hourly_reference
and replaces
the whole backtest table every run (~9s observed) — cheap enough to run
every hour right after the predictions it depends on are refreshed,
rather than on some coarser, easier-to-forget-about schedule.
"""
import logging
import sys
from datetime import datetime, timedelta
from airflow import DAG, Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from epias_sources import LAKE_POOL, SMF_FEATURES_URI

sys.path.insert(0, "/opt/airflow/src")

logger = logging.getLogger(__name__)

# 2026-09-01: a stalled/hung inference run isn't the only way this pipeline
# goes stale silently -- a task can also complete "successfully" while
# genuinely producing nothing new (e.g. an upstream EPIAS outage). execution_
# timeout/dagrun_timeout (below) catch the hang case; this data-level check
# catches the other one, independent of task status. Threshold is 3x the
# normal ~1h write cadence -- wide enough that one missed/retried run doesn't
# false-positive, tight enough to alert within ~3h instead of the ~8h it took
# a human to notice the 2026-08-30/09-01 outage via the dashboard.
FRESHNESS_THRESHOLD_MINUTES = 180


def check_smf_freshness_callable(**context) -> None:
    """Raises (-> task fails -> email_on_failure fires) if gold_smf_forward_snapshot
    hasn't been written to recently. Deliberately reads the table directly
    rather than trusting upstream task state -- the whole point is to catch
    staleness that isn't a task failure/hang."""
    from config import db

    with db(read_only=True) as con:
        lag_minutes = con.execute("""
            SELECT date_diff('minute', MAX(snapshotted_at), CURRENT_TIMESTAMP) AS lag_minutes
            FROM gold_smf_forward_snapshot
        """).fetchone()[0]
    logger.info(f"gold_smf_forward_snapshot freshness: last write {lag_minutes} min ago "
                f"(threshold {FRESHNESS_THRESHOLD_MINUTES} min)")

    if lag_minutes is None or lag_minutes > FRESHNESS_THRESHOLD_MINUTES:
        raise RuntimeError(
            f"🚨 gold_smf_forward_snapshot is stale: last write {lag_minutes} min ago "
            f"(threshold {FRESHNESS_THRESHOLD_MINUTES} min). smf_hourly_inference may be "
            f"stuck, failing silently, or blocked upstream (check EPIAS SMF publication, "
            f"Airflow scheduler health)."
        )

# 2026-09-01: added execution_timeout/dagrun_timeout after a real ~8h outage
# — run_smf_trading_signal hung (process alive, ~0s CPU accumulated) right
# after a transient GCS billing-account suspension, blocking every scheduled
# run behind it via max_active_runs=1. retries alone never helped here: a
# hung task never actually fails, so retry logic never triggers. Without an
# execution_timeout Airflow has no way to know a task is stuck vs. just slow.
# Sizing: run_smf_inference normally completes in well under 20 min (model
# load + BigQuery + prediction for the day's remaining hours); run_smf_trading_signal
# is ~9s observed (see its own docstring above) — 10 min is a generous margin,
# not a realistic expected runtime. dagrun_timeout is the second line of
# defense: even if a future task's own timeout is missed or misconfigured,
# the whole DagRun self-fails after 1h (this DAG is hourly-scheduled, so
# anything still running into the next scheduled slot is already broken) and
# frees the max_active_runs=1 slot for the next run instead of blocking it
# indefinitely.
# email_on_failure was missing here entirely before 2026-09-01 -- unlike
# epias_dag.py (which has had SMTP alerting since ADR-0004), a task failure
# in this DAG never actually notified anyone. Reuses the same SMTP config
# (docker-compose.yml's AIRFLOW__SMTP__*) epias_dag.py already relies on.
default_args = {
    "owner":             "epias_team",
    "retries":           2,
    "retry_delay":       timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=20),
    "email_on_failure":  True,
    "email":             ["mehmetkarahanc@gmail.com"],
}

with DAG(
    dag_id="smf_hourly_inference",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    # Right after the hourly dbt build. On a clock schedule it ran before the build, on hour-old data.
    schedule=[Dataset(SMF_FEATURES_URI)],
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["epias", "ml", "inference", "hourly"],
) as dag:

    run_inference = BashOperator(
        task_id="run_smf_inference",
        bash_command="python /opt/airflow/src/smf_inference.py",
        pool=LAKE_POOL,
    )

    run_trading_signal = BashOperator(
        task_id="run_smf_trading_signal",
        bash_command="python /opt/airflow/src/smf_trading_signal.py",
        execution_timeout=timedelta(minutes=10),
        pool=LAKE_POOL,
    )

    check_freshness = PythonOperator(
        task_id="check_smf_freshness",
        python_callable=check_smf_freshness_callable,
        execution_timeout=timedelta(minutes=5),
    )

    # Dashboard (Streamlit Cloud) reads these Parquet copies from R2, never epias.duckdb.
    # all_done: publish whatever is there even if the signal step failed.
    publish_dashboard = BashOperator(
        task_id="publish_dashboard",
        bash_command="python /opt/airflow/src/publish_dashboard.py",
        execution_timeout=timedelta(minutes=10),
        trigger_rule="all_done",
    )

    run_inference >> run_trading_signal >> check_freshness
    run_trading_signal >> publish_dashboard
