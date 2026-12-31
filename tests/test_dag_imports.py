"""Every DAG file must import cleanly on the production Airflow/Python version.

Runs in CI on Python 3.11 + apache-airflow 2.8.0 (same as the Dockerfile's base image).
"""
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"

EXPECTED_DAG_IDS = {
    "epias_medallion_pipeline_v3",
    "epias_historical_backfill",
    "epias_gop_company_activity_daily",
    "epias_smf_training_weekly",
    "smf_hourly_inference",
}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, "\n".join(f"{k}: {v}" for k, v in dagbag.import_errors.items())


def test_expected_dags_present(dagbag):
    missing = EXPECTED_DAG_IDS - set(dagbag.dag_ids)
    assert not missing, f"missing DAGs: {missing}"


def test_dags_have_owner_and_no_catchup(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag.catchup is False, f"{dag_id} has catchup=True (would replay history on deploy)"
        assert all(t.owner for t in dag.tasks), f"{dag_id} has a task without owner"
