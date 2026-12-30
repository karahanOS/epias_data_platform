import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import smf_trainer as T  # noqa: E402


def test_both_stages_share_the_test_month_and_saved_models_learn_from_it(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # CatBoost writes catboost_info/ to the working folder
    monkeypatch.setattr(T, "_OPTUNA_AVAILABLE", False)
    monkeypatch.setitem(T._DEFAULT_CLF_PARAMS, "iterations", 3)
    monkeypatch.setitem(T._REG_PARAMS, "n_estimators", 3)
    fits = []
    for cls in (T.CatBoostClassifier, T.xgb.XGBRegressor):
        def spy(self, X, y, _fit=cls.fit, **kw):
            fits.append((type(self).__name__, X.index.max()))
            return _fit(self, X, y, **kw)
        monkeypatch.setattr(cls, "fit", spy)

    idx = pd.date_range("2026-01-01", periods=24 * 90, freq="h")
    rng = np.random.default_rng(0)
    df = pd.DataFrame(rng.normal(size=(len(idx), len(T.DIRECTION_FEATURE_COLS))), index=idx,
                      columns=T.DIRECTION_FEATURE_COLS)
    df["smf_try"] = df["ptf_try"] + 1
    df["system_direction"] = rng.choice(T.DIRECTION_CLASSES, len(idx))
    month_start = idx.max() - pd.Timedelta(days=30)

    _, proba, *_ = T.train_direction_classifier(df)
    assert proba.index.equals(idx)
    assert proba[proba.index >= month_start].notna().all().all()
    _, _, _, metrics = T.train_price_regressor(df, proba)
    assert metrics["gip_mae"] > 0

    clf = [end for name, end in fits if name == "CatBoostClassifier"]
    reg = [end for name, end in fits if name == "XGBRegressor"]
    assert max(clf[:-1]) < month_start and clf[-1] == idx.max()
    assert reg[0] < month_start and reg[-1] == idx.max()
