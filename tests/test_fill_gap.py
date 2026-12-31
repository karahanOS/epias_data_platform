import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from fill_gap import fill_day


def _fill(tmp_path, rows, old_rows=None, refetch=False):
    calls = []
    file = tmp_path / "bronze/smf/2026-09-10.parquet"
    if old_rows is not None:
        file.parent.mkdir(parents=True, exist_ok=True)
        file.touch()
    r = fill_day("smf", "bronze/smf", "2026-09-10", lambda ds: rows, tmp_path,
                 lambda data, path: calls.append(("bronze", len(data), path)),
                 lambda s, ds: calls.append(("silver", s, ds)), lambda f: old_rows, refetch)
    return r, len(calls)


def test_fill_day(tmp_path):
    assert _fill(tmp_path / "a", [1, 2]) == ("filled", 2)
    assert _fill(tmp_path / "b", []) == ("empty", 0)
    assert _fill(tmp_path / "c", [1, 2], old_rows=1) == ("exists", 0)
    assert _fill(tmp_path / "d", [1, 2], old_rows=1, refetch=True) == ("filled", 2)
    assert _fill(tmp_path / "e", [1], old_rows=2, refetch=True) == ("kept", 0)
