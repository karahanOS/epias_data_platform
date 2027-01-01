"""
freeze_snapshot.py: copies the lake into a dated, hashed folder for the thesis.

Only READS the live lake. It never opens epias.duckdb in place, because even a read-only
DuckDB connection can block the hourly writer: the file is copied and the copy is opened.
The cutoff must be at least 3 days old, because the live DAGs rewrite only today's and
yesterday's files. Needs Python 3.11+ and duckdb (same version as the Dockerfile).

    python freeze_snapshot.py create --lake C:/epias_lake --out D:/tez_veri --cutoff 2026-12-31 --repo C:/.../epias_data_platform --dry-run
    python freeze_snapshot.py create ... (without --dry-run)
    python freeze_snapshot.py verify D:/tez_veri/tez_veri_2026-12-31

Result:
    silver/ bronze/   Parquet files up to the cutoff, byte for byte
    models/           model files as they are now
    gold/             gold_* tables (written by Python, cannot be rebuilt from Silver), rows up to the cutoff
    code/             git archive of the commit that is checked out, plus uncommitted changes
    manifest.csv      path, size and SHA-256 of every file above
    snapshot.json     cutoff, commit, versions, counts; data_id = SHA-256 of manifest.csv
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

MIN_AGE_DAYS = 3
DB_QUIET_S = 60  # the database file must have been untouched this long before it is copied
PARTITION = re.compile(r"year=(\d{4})/month=(\d{1,2})/day=(\d{1,2})/[^/]+\.parquet$")
BRONZE_DAY = re.compile(r"^(\d{4}-\d{2}-\d{2})\.parquet$")
BRONZE_BACKFILL = re.compile(r"^backfill_(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\.parquet$")


def file_date(rel: str) -> date | None:
    """The day a Silver/Bronze file belongs to (first day of a backfill chunk), or None if the name says nothing."""
    if m := PARTITION.search(rel):
        return date(*map(int, m.groups()))
    name = rel.rsplit("/", 1)[-1]
    if m := BRONZE_DAY.match(name) or BRONZE_BACKFILL.match(name):
        return date.fromisoformat(m.group(1))
    return None


def select_files(lake: Path, cutoff: date) -> tuple[dict[str, tuple[int, int]], list[str]]:
    """({relative path: (size, mtime_ns)}, [files with an unknown name])."""
    chosen, unknown = {}, []
    for top in ("silver", "bronze", "models"):
        for folder, dirs, names in os.walk(lake / top):
            dirs[:] = [d for d in dirs if not d.startswith(".")]  # .tmp_/.old_ folders of a running swap
            for name in names:
                if name.startswith("."):
                    continue
                path = Path(folder) / name
                rel = path.relative_to(lake).as_posix()
                if top != "models":
                    day = file_date(rel)
                    if day is None:
                        unknown.append(rel)
                        continue
                    if day > cutoff:
                        continue
                st = path.stat()
                chosen[rel] = (st.st_size, st.st_mtime_ns)
    return dict(sorted(chosen.items())), sorted(unknown)


def sha256(path: Path) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def copy_database(src: Path, dst: Path, wait_s: int = 1800) -> None:
    """Copies the file while nobody writes it: no WAL, quiet for DB_QUIET_S, unchanged during the copy."""
    wal = src.with_name(src.name + ".wal")
    deadline = time.monotonic() + wait_s
    while True:
        before = src.stat()
        if not wal.exists() and time.time() - before.st_mtime >= DB_QUIET_S:
            shutil.copyfile(src, dst)
            after = src.stat()
            if (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns) and not wal.exists():
                return
        if time.monotonic() > deadline:
            raise SystemExit(f"{src.name} stayed busy for {wait_s} s; try again outside the hourly run.")
        time.sleep(10)


def export_gold(db_copy: Path, out: Path, cutoff: date) -> dict:
    out.mkdir()
    result = {}
    with duckdb.connect(str(db_copy), read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        tables = [r[0] for r in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main' AND table_name LIKE 'gold\\_%' ESCAPE '\\' "
            "ORDER BY 1").fetchall()]
        for table in tables:
            cols = {r[0] for r in con.execute(f'DESCRIBE "{table}"').fetchall()}
            day = next((c for c in ("predicted_date", "date") if c in cols), None)
            if day is None:
                result[table] = "skipped: no date column"
                continue
            con.execute(f"""COPY (SELECT * FROM "{table}" WHERE CAST({day} AS DATE) <= DATE '{cutoff}' ORDER BY ALL)
                            TO '{(out / table).as_posix()}.parquet' (FORMAT parquet, COMPRESSION zstd)""")
            result[table] = con.execute(
                f"""SELECT count(*) FROM "{table}" WHERE CAST({day} AS DATE) <= DATE '{cutoff}'""").fetchone()[0]
    return result


def record_code(repo: Path, out: Path) -> dict:
    def git(*args: str) -> bytes:
        return subprocess.run(["git", "--no-optional-locks", "-C", str(repo), *args], check=True, capture_output=True).stdout

    out.mkdir()
    commit = git("rev-parse", "HEAD").decode().strip()
    (out / "repo.zip").write_bytes(git("archive", "--format=zip", "HEAD"))
    diff = git("diff", "--binary", "HEAD")  # tracked files only, so never .env
    if diff:
        (out / "uncommitted.patch").write_bytes(diff)
    return {"commit": commit, "branch": git("rev-parse", "--abbrev-ref", "HEAD").decode().strip(),
            "commit_date": git("show", "-s", "--format=%cI", "HEAD").decode().strip(), "uncommitted_changes": bool(diff)}


def check_cutoff(cutoff: date) -> None:
    if (date.today() - cutoff).days < MIN_AGE_DAYS:
        raise SystemExit(f"Cutoff {cutoff} is less than {MIN_AGE_DAYS} days old: the live pipeline may still change those files.")


def create(lake: Path, out: Path, cutoff: date, repo: Path, dry_run: bool = False) -> Path | None:
    lake, out = lake.resolve(), out.resolve()
    check_cutoff(cutoff)
    if out == lake or lake in out.parents:
        raise SystemExit("--out must be outside the lake.")
    final = out / f"tez_veri_{cutoff}"
    if final.exists():
        raise SystemExit(f"{final} already exists; a frozen copy is never overwritten.")
    files, unknown = select_files(lake, cutoff)
    if not any(rel.startswith("silver/") for rel in files):
        raise SystemExit(f"No Silver files up to {cutoff} under {lake}.")
    database = lake / "epias.duckdb"
    db_size = database.stat().st_size if database.exists() else 0
    size = sum(s for s, _ in files.values())
    # the destination may not exist yet: ask its nearest existing parent
    free = shutil.disk_usage(next(p for p in (out, *out.parents) if p.exists())).free
    print(f"{len(files)} files, {size / 1e9:.2f} GB + {db_size / 1e9:.2f} GB database (temporary); free at target: {free / 1e9:.1f} GB")
    if unknown:
        print(f"Not copied, unknown name ({len(unknown)}): {', '.join(unknown[:10])}")
    if (size + db_size) * 1.1 > free:
        raise SystemExit("Not enough free space.")
    if dry_run:
        return None

    partial = out / f".partial_{final.name}"
    shutil.rmtree(partial, ignore_errors=True)  # left over from an interrupted run of this script
    partial.mkdir(parents=True)
    try:
        for rel in files:
            target = partial / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(lake / rel, target)
        if select_files(lake, cutoff)[0] != files:
            raise SystemExit("Files up to the cutoff changed during the copy (a backfill running?). Nothing was kept; run again.")
        gold = {}
        if db_size:
            db_copy = partial / "epias_copy.duckdb"
            copy_database(database, db_copy)
            gold = export_gold(db_copy, partial / "gold", cutoff)
            db_copy.unlink()
        code = record_code(repo, partial / "code")

        manifest = partial / "manifest.csv"
        paths = sorted(p.relative_to(partial).as_posix() for p in partial.rglob("*") if p.is_file())
        with open(manifest, "w", newline="\n", encoding="utf-8") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["path", "bytes", "sha256"])
            w.writerows([p, (partial / p).stat().st_size, sha256(partial / p)] for p in paths)
        info = {
            "name": final.name, "cutoff": str(cutoff), "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "data_id": sha256(manifest), "files": len(paths), "code": code, "gold_rows": gold,
            "not_copied_unknown_name": unknown, "python": platform.python_version(), "duckdb": duckdb.__version__,
            "script_sha256": sha256(Path(__file__)),
        }
        (partial / "snapshot.json").write_text(json.dumps(info, indent=2, ensure_ascii=False), encoding="utf-8")
        for p in partial.rglob("*"):
            if p.is_file():
                p.chmod(0o444)
        partial.rename(final)
    except BaseException:
        shutil.rmtree(partial, ignore_errors=True)
        raise
    print(f"{final}\ndata_id {info['data_id']}")
    return final


def verify(snapshot: Path) -> list[str]:
    """Problems found: changed or missing files. Extra files (e.g. a rebuilt epias.duckdb) are allowed."""
    info = json.loads((snapshot / "snapshot.json").read_text(encoding="utf-8"))
    problems = [] if sha256(snapshot / "manifest.csv") == info["data_id"] else ["manifest.csv changed"]
    with open(snapshot / "manifest.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            path = snapshot / row["path"]
            if not path.exists():
                problems.append(f"missing {row['path']}")
            elif sha256(path) != row["sha256"]:
                problems.append(f"changed {row['path']}")
    return problems


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)
    c = sub.add_parser("create")
    c.add_argument("--lake", type=Path, required=True)
    c.add_argument("--out", type=Path, required=True)
    c.add_argument("--cutoff", type=date.fromisoformat, required=True, help="last day to include, YYYY-MM-DD")
    c.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2], help="checkout the live pipeline runs from")
    c.add_argument("--dry-run", action="store_true", help="print file count and size, copy nothing")
    v = sub.add_parser("verify")
    v.add_argument("snapshot", type=Path)
    a = p.parse_args()
    if a.command == "create":
        final = create(a.lake, a.out, a.cutoff, a.repo, a.dry_run)
        if final is None:
            return
        a.snapshot = final
    problems = verify(a.snapshot)
    print("\n".join(problems) or "verify: all files match the manifest")
    sys.exit(bool(problems))


if __name__ == "__main__":
    main()
