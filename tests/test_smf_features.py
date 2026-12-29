import datetime
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import smf_features  # noqa: E402
from smf_features import build_smf_features  # noqa: E402


def test_calendar_uses_turkey_time(monkeypatch):
    monkeypatch.setattr(smf_features, "_TR_HOLIDAYS", {datetime.date(2026, 10, 29)})
    # Friday 22:00 UTC is Saturday 01:00 in Turkey; 28 October 21:00 UTC is already the 29 October holiday
    idx = pd.DatetimeIndex(["2026-12-25 22:00", "2026-10-28 21:00"])
    out = build_smf_features(pd.DataFrame({"smf_try": [1.0, 2.0]}, index=idx))
    assert out["hour"].tolist() == [1, 0]
    assert out["is_weekend"].tolist() == [1, 0]
    assert out["is_holiday"].tolist() == [0, 1]


def test_rolling_features_only_use_published_smf():
    idx = pd.date_range("2026-01-01", periods=60, freq="h")
    smf = pd.Series(1.0, index=idx)
    smf.iloc[-5:] = 999.0  # the target hour and the 4 before it are not published yet
    out = build_smf_features(pd.DataFrame({"smf_try": smf}))
    assert out["smf_rolling_max_24h"].iloc[-1] == 1.0
