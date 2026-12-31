import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import config  # noqa: E402
import silver  # noqa: E402
import silver_lookback_fix  # noqa: E402


@pytest.fixture
def lake(tmp_path, monkeypatch):
    for mod in (config, silver, silver_lookback_fix):
        monkeypatch.setattr(mod, "LAKE_ROOT", tmp_path)
    return tmp_path


def smf_rows(n):
    return [{"date": f"2026-01-01T{h:02d}:00:00+03:00", "hour": f"{h:02d}:00", "systemMarginalPrice": 1000 + h}
            for h in range(n)]


class FakeClient:
    def __init__(self, rows):
        self.rows = rows

    def get_smf(self, start, end):
        return self.rows


def read_silver(lake, source):
    return pd.read_parquet(next((lake / "silver" / source).rglob("*.parquet")))


def test_silver_parses_utc_partitions_and_dedups(lake):
    config.write_bronze(smf_rows(24) + smf_rows(2), "bronze/smf/2026-01-01.parquet")  # 2 dupes
    assert silver.run("smf", "2026-01-01") == 24
    df = read_silver(lake, "smf")
    assert str(df["date"].dt.tz) == "UTC"
    assert df["date"].min() == pd.Timestamp("2025-12-31T21:00:00Z")  # 00:00 Istanbul
    assert df["systemMarginalPrice"].dtype == "float64"
    assert (lake / "silver/smf/year=2026/month=01/day=01").is_dir()


def test_silver_rerun_replaces_partition_not_appends(lake):
    config.write_bronze(smf_rows(24), "bronze/smf/2026-01-01.parquet")
    silver.run("smf", "2026-01-01")
    silver.run("smf", "2026-01-01")
    assert len(read_silver(lake, "smf")) == 24
    assert len(list((lake / "silver/smf").rglob("*.parquet"))) == 1


def test_lookback_fills_late_hours_but_never_shrinks_bronze(lake):
    config.write_bronze(smf_rows(22), "bronze/smf/2026-01-01.parquet")  # hours 22-23 not settled yet
    assert silver_lookback_fix.fix_partition(FakeClient(smf_rows(24)), "smf", "2026-01-01") == 24
    assert silver_lookback_fix.fix_partition(FakeClient(smf_rows(5)), "smf", "2026-01-01") == 0  # API hiccup
    assert len(pd.read_parquet(lake / "bronze/smf/2026-01-01.parquet")) == 24
    assert len(read_silver(lake, "smf")) == 24


def test_lookback_tries_every_source_before_failing(monkeypatch):
    tried = []

    def fake(client, source, date_str):
        tried.append(source)
        if source == "smf":
            raise ConnectionError("API down")
        return 1

    monkeypatch.setattr(silver_lookback_fix, "fix_partition", fake)
    with pytest.raises(RuntimeError, match="smf"):
        silver_lookback_fix.fix_day(None, "2026-01-01")
    assert tried == list(silver_lookback_fix.LOOKBACK_SOURCES)
