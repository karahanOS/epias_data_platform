import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import smf_inference as I  # noqa: E402
import smf_trainer as T  # noqa: E402


def test_saved_model_learns_from_the_test_month_and_price_is_the_gip_rule(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # CatBoost writes catboost_info/ to the working folder
    monkeypatch.setattr(T, "_OPTUNA_AVAILABLE", False)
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

    model, features, *_ = T.train_direction_classifier(df)
    assert fits[0] < idx.max() - pd.Timedelta(days=30)
    assert fits[-1] == idx.max()

    rows = df[features].tail(3).assign(ptf_try=[2000.0, 2000.0, 100.0], gip_ptf_gap=[150.0, None, -500.0])
    out = I._predict({"direction_model": model, "direction_classes": T.DIRECTION_CLASSES},
                     I._cast_to_model_input(rows, features))
    assert out["predicted_smf"].tolist() == [2150.0, 2000.0, 0.0]  # GİP price, no trades yet -> PTF, floor
    assert np.allclose(out[I._PROBA_COLS].sum(axis=1), 1)
