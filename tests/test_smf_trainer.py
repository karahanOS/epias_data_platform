import contextlib
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import smf_inference as I  # noqa: E402
import smf_trainer as T  # noqa: E402
from smf_price import GapForest  # noqa: E402


def test_saved_model_learns_from_the_test_month_and_prices_follow_the_lead(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # CatBoost writes catboost_info/ to the working folder
    monkeypatch.setitem(T._DEFAULT_CLF_PARAMS, "iterations", 3)
    fits = []

    def spy(self, X, y, _fit=T.CatBoostClassifier.fit, **kw):
        fits.append(X.index.max())
        return _fit(self, X, y, **kw)
    monkeypatch.setattr(T.CatBoostClassifier, "fit", spy)

    idx = pd.date_range("2026-01-01", periods=24 * 90, freq="h")
    rng = np.random.default_rng(0)
    df = pd.DataFrame(rng.normal(size=(len(idx), len(T.DIRECTION_FEATURE_COLS))), index=idx,
                      columns=T.DIRECTION_FEATURE_COLS)
    df["system_direction"] = rng.choice(T.DIRECTION_CLASSES, len(idx))

    df["smf_try"] = df["ptf_try"] + df["system_direction"].map(
        {"ENERGY_DEFICIT": 500, "ENERGY_SURPLUS": -700, "IN_BALANCE": 0})

    model, price_model, features, *_ = T.train_direction_classifier(df)
    assert fits[0] < idx.max() - pd.Timedelta(days=30)
    assert fits[-1] == idx.max()

    rows = df[features].tail(3).assign(ptf_try=[2000.0, 2000.0, 100.0], gip_ptf_gap=[150.0, None, -500.0])
    artifact = {"direction_model": model, "price_model": price_model, "direction_classes": T.DIRECTION_CLASSES}
    X = I._cast_to_model_input(rows, features)
    out = I._predict(artifact, X, 24)
    assert out["predicted_smf"].tolist() == [2150.0, 2000.0, 0.0]  # GİP price, no trades yet -> PTF, floor
    assert out["smf_low"].isna().all()

    near = I._predict(artifact, X, [2, 12, 12.5])
    assert near["predicted_smf"].iloc[0] in (2500.0, 2000.0, 1300.0)
    assert near["smf_low"].iloc[:2].tolist() == [1300.0, 1300.0] and near["smf_high"].iloc[:2].tolist() == [2500.0, 2500.0]
    assert near["predicted_smf"].iloc[2] == 0.0 and near["smf_low"].isna().tolist() == [False, False, True]
    ptf = X["ptf_try"].iloc[:2]
    assert (near["deficit_low"].iloc[:2] >= ptf).all() and (near["surplus_high"].iloc[:2] <= ptf).all()
    assert near[["deficit_low", "surplus_high"]].isna().all(axis=1).tolist() == [False, False, True]
    assert near["gip_rule_smf"].tolist() == out["predicted_smf"].tolist()


def test_new_price_columns_are_added_to_an_old_table_and_can_be_empty(monkeypatch):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE gold_smf_predictions ({I._PREDICTIONS_DDL})")
    monkeypatch.setattr(I, "db", lambda **_: contextlib.nullcontext(con))
    row = pd.Series({"predicted_smf": 2000.0, "smf_low": 1000.0, "smf_high": 3000.0, "gip_rule_smf": 2100.0,
                     "deficit_low": 2000.0, "deficit_high": 3100.0, "surplus_low": 900.0, "surplus_high": 1999.0, "last_trade_smf": 2050.0,
                     "predicted_direction": "IN_BALANCE", **dict.fromkeys(I._PROBA_COLS, 0.3)})
    ts = pd.Timestamp("2026-12-30 10:00")
    I.prepare_tables()
    I.write_prediction(ts, row)
    I.write_prediction(ts, row.where(~row.index.isin(["smf_low", "smf_high"]), None))
    assert con.execute("SELECT hour, predicted_smf, smf_low, smf_high, gip_rule_smf FROM gold_smf_predictions"
                       ).fetchall() == [(13, 2000.0, None, None, 2100.0)]
    I.write_fixed_horizon_snapshot(ts, row, 1.9)
    assert con.execute(f"SELECT {', '.join(I._PRICE_COLS)} FROM gold_smf_forward_snapshot").fetchall() == [
        (1000.0, 3000.0, 2100.0, 2000.0, 3100.0, 900.0, 1999.0, 2050.0)]


def test_price_check_of_the_range():
    X = pd.DataFrame({"x": np.zeros(200)})
    direction, gap = np.repeat([0, 1], 100), np.r_[np.arange(1, 101), -np.arange(1, 101)].astype(float)
    forest = GapForest().fit(X, direction, gap, np.ones(200))
    proba = np.array([[1.0, 0, 0], [0, 1.0, 0], [0.2, 0.2, 0.6]])
    got = forest.quantiles(X.head(3), proba, np.tile([0.1, 0.5, 0.9], (3, 1)))
    assert np.allclose(got, [[10, 50, 90], [-91, -51, -11], [-50, 0, 50]], atol=1.01)
