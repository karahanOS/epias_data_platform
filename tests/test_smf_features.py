import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from smf_features import build_smf_features, smf_from_gap  # noqa: E402


def test_hour_of_day_is_turkey_time():
    # 21:00 UTC is midnight in Turkey, 03:00 UTC is 06:00
    out = build_smf_features(pd.DataFrame(index=pd.DatetimeIndex(["2026-12-25 21:00", "2026-12-26 03:00"])))
    assert out["hour_sin"].round(6).tolist() == [0, 1]
    assert out["hour_cos"].round(6).tolist() == [1, 0]


def test_price_is_ptf_plus_gap_and_never_below_zero():
    assert smf_from_gap([100.0, -500.0], pd.Series([2000.0, 300.0])).tolist() == [2100.0, 0.0]
