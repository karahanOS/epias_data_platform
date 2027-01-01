"""Freeze and coverage scripts on a small synthetic lake written by the project's own Bronze -> Silver code."""
import csv
import sys
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "research" / "thesis_data")]

import config  # noqa: E402
import coverage_report  # noqa: E402
import freeze_snapshot  # noqa: E402
import silver  # noqa: E402

START, CUTOFF = date(2026, 1, 1), date(2026, 1, 3)


def day_rows(d, hours=range(24), **values):
    return [{"date": f"{d}T{h:02d}:00:00+03:00", "hour": f"{h:02d}:00", "time": f"{h:02d}:00", **values} for h in hours]


@pytest.fixture
def lake(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    for mod in (config, silver):
        monkeypatch.setattr(mod, "LAKE_ROOT", root)
    for i in range(5):  # 1-5 January; 4 and 5 are after the cutoff
        d = START + timedelta(days=i)
        smf_hours = [h for h in range(24) if not (i == 1 and h in (0, 1, 2, 23))]  # two gaps on 2 January
        data = {
            "pricing": day_rows(d, price=1000.0, priceUsd=30.0, priceEur=28.0),
            "smf": day_rows(d, smf_hours, systemMarginalPrice=1200.0),
            "system_direction": day_rows(d, systemDirection="Enerji Açığı"),
            "consumption": [r | {"consumption": 10000.0 if (i, r["hour"]) == (2, "12:00") else 40000.0} for r in day_rows(d)],
        }
        for source, rows in data.items():
            config.write_bronze(rows, f"bronze/{source}/{d}.parquet")
            silver.run(source, str(d))
    (root / "models").mkdir()
    (root / "models" / "m.joblib").write_bytes(b"model")
    with duckdb.connect(str(root / "epias.duckdb")) as con:
        con.execute("""CREATE TABLE gold_smf_forward_snapshot AS
                       SELECT CAST(d AS DATE) AS predicted_date, 5 AS hour, 1.0 AS predicted_smf
                       FROM generate_series(DATE '2026-01-01', DATE '2026-01-05', INTERVAL 1 DAY) t(d)""")
        con.execute("CREATE TABLE stg_smf AS SELECT 1 AS x")  # rebuilt from Silver, so not exported
    monkeypatch.setattr(freeze_snapshot, "DB_QUIET_S", 0)
    return root


def state(root):
    return {p.relative_to(root).as_posix(): (p.stat().st_mtime_ns, freeze_snapshot.sha256(p)) for p in root.rglob("*") if p.is_file()}


def test_freeze_stops_at_cutoff_and_leaves_the_lake_untouched(lake, tmp_path):
    before = state(lake)
    snap = freeze_snapshot.create(lake, tmp_path / "out", CUTOFF, ROOT)
    assert state(lake) == before
    assert freeze_snapshot.verify(snap) == []
    assert len(list((snap / "silver/smf").rglob("*.parquet"))) == 3
    assert not (snap / "bronze/smf/2026-01-04.parquet").exists()
    assert (snap / "models/m.joblib").exists() and (snap / "code/repo.zip").exists()
    assert [p.name for p in (snap / "gold").iterdir()] == ["gold_smf_forward_snapshot.parquet"]
    assert duckdb.sql(f"SELECT count(*), max(predicted_date) FROM '{snap}/gold/*.parquet'").fetchall() == [(3, CUTOFF)]
    assert not list(snap.glob("*.duckdb"))

    changed = snap / "bronze/smf/2026-01-01.parquet"
    changed.chmod(0o644)
    changed.write_bytes(b"x")
    (snap / "models/m.joblib").chmod(0o644)  # Windows does not delete read-only files
    (snap / "models/m.joblib").unlink()
    assert freeze_snapshot.verify(snap) == ["changed bronze/smf/2026-01-01.parquet", "missing models/m.joblib"]
    with pytest.raises(SystemExit, match="never overwritten"):
        freeze_snapshot.create(lake, tmp_path / "out", CUTOFF, ROOT)


def test_freeze_refuses_unsafe_requests(lake, tmp_path):
    with pytest.raises(SystemExit, match="days old"):
        freeze_snapshot.create(lake, tmp_path / "out", date.today(), ROOT)
    with pytest.raises(SystemExit, match="outside the lake"):
        freeze_snapshot.create(lake, lake / "copy", CUTOFF, ROOT)
    assert freeze_snapshot.create(lake, tmp_path / "out", CUTOFF, ROOT, dry_run=True) is None
    assert not (tmp_path / "out").exists()


def test_freeze_keeps_nothing_when_old_files_change_during_the_copy(lake, tmp_path, monkeypatch):
    real = freeze_snapshot.shutil.copyfile

    def copy_and_touch(src, dst):
        real(src, dst)
        (lake / "silver/smf/year=2026/month=01/day=01/late.parquet").write_bytes(b"new")

    monkeypatch.setattr(freeze_snapshot.shutil, "copyfile", copy_and_touch)
    with pytest.raises(SystemExit, match="changed during the copy"):
        freeze_snapshot.create(lake, tmp_path / "out", CUTOFF, ROOT)
    assert list((tmp_path / "out").iterdir()) == []


def test_coverage_counts_missing_hours_and_gaps(lake, tmp_path):
    snap = freeze_snapshot.create(lake, tmp_path / "out", CUTOFF, ROOT)
    out = tmp_path / "report"
    rows = {r["seri"]: r for r in coverage_report.report(snap, out, START, coverage_report.STAGING)}
    assert (rows["PTF"]["beklenen"], rows["PTF"]["eksik"]) == (72, 0)
    assert (rows["SMF"]["eksik"], rows["SMF"]["en_uzun_bosluk"]) == (4, 3)
    assert rows["Sistem yönü"]["eksik"] == 0  # text column
    assert rows["KGÜP toplam"]["durum"] == "kaynak yok"
    with open(out / "eksik_araliklar.csv", newline="", encoding="utf-8") as f:
        gaps = [(r["baslangic"], r["adet"]) for r in csv.DictReader(f, delimiter=";") if r["seri"] == "SMF"]
    assert gaps == [("2026-01-02 00:00:00", "3"), ("2026-01-02 23:00:00", "1")]  # Turkey time
    text = (out / "kapsam_raporu.md").read_text(encoding="utf-8")
    assert "| Tüketim, komşu iki saatin ortalamasının %70'inden düşük (yarım çekilmiş saat olabilir) | 1 / 72 |" in text
    assert "**0 / 72**" in text  # core series without any source make every hour incomplete


def test_every_dictionary_series_exists_in_the_staging_models():
    for s in coverage_report.read_series():
        assert None not in s.values() and None not in s, s["seri"]
        assert (coverage_report.STAGING / f"{s['tablo']}.sql").exists(), s["tablo"]
