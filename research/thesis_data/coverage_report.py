"""
coverage_report.py: coverage and missing hours of every thesis series in a frozen copy.

Runs on the folder made by freeze_snapshot.py, never on the live lake. It builds the
project's own dbt staging models over the snapshot's Silver files in a temporary DuckDB
file, so it checks the same (date, hour) rows that the analyses use. The series come from
veri_sozlugu.csv next to this file. Nothing after the cutoff is read into the report.

    python coverage_report.py D:/tez_veri/tez_veri_2026-12-31 --out D:/tez_veri/kapsam_2026-12-31

Writes kapsam_raporu.md, kapsam_ozet.csv, kapsam_aylik.csv, eksik_araliklar.csv.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import tempfile
from datetime import date
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
STAGING = HERE.parents[1] / "epias_dbt" / "models" / "staging"
SOURCE = re.compile(r"\{\{\s*source\('silver',\s*'(\w+)'\)\s*\}\}")
REF = re.compile(r"\{\{\s*ref\('(\w+)'\)\s*\}\}")
CONFIG = re.compile(r"\{\{\s*config\(.*?\)\s*\}\}", re.S)


def read_series() -> list[dict]:
    with open(HERE / "veri_sozlugu.csv", newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f, delimiter=";"))


def build_model(con, name: str, snapshot: Path, staging: Path, done: dict[str, bool]) -> bool:
    """Creates the staging table `name` and what it refers to. False when its Silver source is not in the snapshot."""
    if name in done:
        return done[name]
    sql = CONFIG.sub("", (staging / f"{name}.sql").read_text(encoding="utf-8"))
    ready = all([any((snapshot / "silver" / s).glob("year=*/month=*/day=*/*.parquet")) for s in SOURCE.findall(sql)]
                + [build_model(con, r, snapshot, staging, done) for r in REF.findall(sql)])
    if ready:
        sql = SOURCE.sub(lambda m: f"read_parquet('{(snapshot / 'silver' / m.group(1)).as_posix()}/year=*/month=*/day=*/*.parquet', "
                                   "hive_partitioning=true, union_by_name=true)", sql)
        sql = REF.sub(r"\1", sql)
        if "{{" in sql or "{%" in sql:
            raise SystemExit(f"{name}: unexpected template code")
        con.execute(f"CREATE TABLE {name} AS {sql}")
    done[name] = ready
    return ready


def measure(con, series: list[dict], start: date, cutoff: date, snapshot: Path, staging: Path) -> list[dict]:
    """Fills table `filled(seri, tur, date, hour, ok)` and returns one summary dict per series."""
    con.execute(f"""
        CREATE TABLE slots AS
        SELECT CAST(d AS DATE) AS date, h AS hour
        FROM generate_series(DATE '{start}', DATE '{cutoff}', INTERVAL 1 DAY) AS a(d), range(24) AS b(h)""")
    con.execute("CREATE TABLE filled (seri VARCHAR, tur VARCHAR, date DATE, hour BIGINT, ok BOOLEAN)")
    built: dict[str, bool] = {}
    summary = []
    for s in series:
        row = {"seri": s["seri"], "tur": s["tur"], "cekirdek": s["cekirdek"]}
        summary.append(row)
        if not build_model(con, s["tablo"], snapshot, staging, built):
            row["durum"] = "kaynak yok"
            continue
        hour = "0" if s["tur"] == "günlük" else "CAST(hour AS BIGINT)"
        is_text = con.execute(f"SELECT typeof({s['sutun']}) = 'VARCHAR' FROM {s['tablo']} LIMIT 1").fetchone()
        number = "NULL::DOUBLE" if is_text and is_text[0] else "v"
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE one AS
            SELECT date, hour, count(v) AS n, count(*) FILTER (WHERE v IS NULL) AS n_null,
                   min({number}) AS lo, max({number}) AS hi, bool_and({number} = 0) AS zero
            FROM (SELECT date, {hour} AS hour, {s['sutun']} AS v FROM {s['tablo']})
            WHERE date BETWEEN DATE '{start}' AND DATE '{cutoff}'
            GROUP BY ALL""")
        need = int(s["satir_saat"])
        keep = {"günlük": "WHERE g.hour = 0 AND isodow(g.date) < 6", "olay": "WHERE o.n > 0"}.get(s["tur"], "")
        con.execute(f"""
            INSERT INTO filled
            SELECT '{s['seri']}', '{s['tur']}', g.date, g.hour, coalesce(o.n >= {need}, false)
            FROM slots g LEFT JOIN one o USING (date, hour) {keep}""")
        first, last, lo, hi, zeros = con.execute(f"""
            SELECT min(date + to_hours(hour)) FILTER (WHERE n >= {need}), max(date + to_hours(hour)) FILTER (WHERE n >= {need}),
                   min(lo), max(hi), count(*) FILTER (WHERE zero) FROM one""").fetchone()
        expected, ok, inner = con.execute(f"""
            SELECT count(*), count(*) FILTER (WHERE ok),
                   count(*) FILTER (WHERE NOT ok AND date + to_hours(hour) BETWEEN ? AND ?)
            FROM filled WHERE seri = '{s['seri']}'""", [first, last]).fetchone()
        row |= {"durum": "var" if first else "boş", "ilk": first, "son": last,
                "beklenen": None if s["tur"] == "olay" else expected, "dolu": ok,
                "eksik": None if s["tur"] == "olay" else expected - ok,
                "eksik_ilk_son_arasi": None if s["tur"] == "olay" else inner,
                "sifir": zeros, "en_kucuk": lo, "en_buyuk": hi}
    # runs of consecutive missing slots: rn grows by one per slot of the series, so slot number minus rn is constant in a run
    con.execute("""
        CREATE TABLE gaps AS
        WITH numbered AS (
            SELECT *, row_number() OVER (PARTITION BY seri ORDER BY date, hour) AS slot FROM filled WHERE tur <> 'olay'
        ), missing AS (
            SELECT *, slot - row_number() OVER (PARTITION BY seri ORDER BY slot) AS run FROM numbered WHERE NOT ok
        )
        SELECT seri, tur, min(date + to_hours(hour)) AS baslangic, max(date + to_hours(hour)) AS bitis, count(*) AS adet
        FROM missing GROUP BY seri, tur, run""")
    longest = dict(con.execute("SELECT seri, max(adet) FROM gaps GROUP BY 1").fetchall())
    for row in summary:
        if row.get("beklenen"):
            row["en_uzun_bosluk"] = longest.get(row["seri"], 0)
    return summary


def cross_checks(con, start: date, cutoff: date) -> list[tuple[str, str]]:
    """(check, result). A check whose tables are not in the snapshot is left out."""
    have = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
    window = f"a.date BETWEEN DATE '{start}' AND DATE '{cutoff}'"
    out = []

    def add(text: str, tables: set[str], sql: str) -> None:
        if tables <= have:
            n, total = con.execute(sql).fetchone()
            out.append((text, f"{n} / {total}"))

    add("K.PTF, kesinleşen PTF'den 0,01 TL'den fazla farklı", {"stg_interim_mcp", "stg_pricing"}, f"""
        SELECT count(*) FILTER (WHERE abs(a.interim_ptf_try - b.ptf_try) > 0.01), count(*)
        FROM stg_interim_mcp a JOIN stg_pricing b USING (date, hour) WHERE {window}""")
    add("Yön açık iken SMF < PTF ya da fazla iken SMF > PTF", {"stg_system_direction", "stg_smf", "stg_pricing"}, f"""
        SELECT count(*) FILTER (WHERE (a.system_direction = 'ENERGY_DEFICIT' AND s.smf_try < p.ptf_try)
                                   OR (a.system_direction = 'ENERGY_SURPLUS' AND s.smf_try > p.ptf_try)), count(*)
        FROM stg_system_direction a JOIN stg_smf s USING (date, hour) JOIN stg_pricing p USING (date, hour) WHERE {window}""")
    for label, table, col, imb in (("Tüketim", "stg_load_vs_actual", "actual_consumption", "total_consumption_mwh"),
                                   ("Üretim", "stg_generation", "total_generation_mwh", "total_generation_mwh")):
        add(f"{label}, komşu iki saatin ortalamasının %70'inden düşük (yarım çekilmiş saat olabilir)", {table}, f"""
            SELECT count(*) FILTER (WHERE v < 0.7 * (before + after) / 2), count(*) FROM (
                SELECT a.date, {col} AS v, lag({col}) OVER w AS before, lead({col}) OVER w AS after
                FROM {table} a WINDOW w AS (ORDER BY a.date, a.hour)) a WHERE {window}""")
        add(f"{label}, üretim eksi tüketim tablosundaki kopyasından %1'den fazla farklı", {table, "stg_imbalance"}, f"""
            SELECT count(*) FILTER (WHERE abs(b.{imb} - a.{col}) > 0.01 * abs(a.{col})), count(*)
            FROM {table} a JOIN stg_imbalance b USING (date, hour) WHERE {window}""")
    add("YAL ve YAT'ın ikisi de sıfır ya da boş", {"stg_order_up", "stg_order_down"}, f"""
        SELECT count(*) FILTER (WHERE coalesce(a.up_regulation_delivered_mwh, 0) = 0
                                  AND coalesce(b.down_regulation_delivered_mwh, 0) = 0), count(*)
        FROM stg_order_up a JOIN stg_order_down b USING (date, hour) WHERE {window}""")
    return out


def tr(x) -> str:
    """Turkish number and date format for the report."""
    if x is None:
        return "-"
    if hasattr(x, "strftime"):
        return x.strftime("%d.%m.%Y %H:%M")
    if isinstance(x, float):
        x = round(x, 2)
    return f"{x:,}".replace(",", " ").replace(".", ",").replace(" ", ".")


def write_csv(con, query: str, path: Path) -> None:
    con.execute(f"COPY ({query}) TO '{path.as_posix()}' (HEADER, DELIMITER ';')")


def report(snapshot: Path, out: Path, start: date, staging: Path) -> list[dict]:
    info = json.loads((snapshot / "snapshot.json").read_text(encoding="utf-8"))
    cutoff = date.fromisoformat(info["cutoff"])
    out.mkdir(parents=True, exist_ok=True)
    series = read_series()
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect(f"{tmp}/coverage.duckdb") as con:
        con.execute("SET TimeZone = 'UTC'")  # as in epias_dbt/profiles.yml
        summary = measure(con, series, start, cutoff, snapshot, staging)
        checks = cross_checks(con, start, cutoff)

        core = [r["seri"] for r in summary if r["cekirdek"] == "evet"]
        quoted = ", ".join(f"'{c}'" for c in core)
        # a core series with no rows at all leaves no `filled` rows, hence the count
        core_total, core_ok = con.execute(f"""
            SELECT count(*), count(*) FILTER (WHERE n = {len(core)}) FROM (
                SELECT g.date, g.hour, count(*) FILTER (WHERE f.ok) AS n
                FROM slots g LEFT JOIN filled f ON f.date = g.date AND f.hour = g.hour AND f.seri IN ({quoted}) GROUP BY ALL)""").fetchone()

        write_csv(con, """SELECT seri, strftime(date, '%Y-%m') AS ay, count(*) AS beklenen, count(*) FILTER (WHERE ok) AS dolu,
                                 count(*) FILTER (WHERE NOT ok) AS eksik
                          FROM filled WHERE tur <> 'olay' GROUP BY ALL ORDER BY ALL""", out / "kapsam_aylik.csv")
        write_csv(con, "SELECT * FROM gaps ORDER BY seri, baslangic", out / "eksik_araliklar.csv")
        biggest = con.execute("SELECT seri, baslangic, bitis, adet, tur FROM gaps ORDER BY adet DESC, seri, baslangic LIMIT 15").fetchall()

    fields = ["seri", "tur", "cekirdek", "durum", "ilk", "son", "beklenen", "dolu", "eksik", "eksik_ilk_son_arasi",
              "en_uzun_bosluk", "sifir", "en_kucuk", "en_buyuk"]
    with open(out / "kapsam_ozet.csv", "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fields, delimiter=";")
        w.writeheader()
        w.writerows(summary)

    lines = [
        "# Veri kapsam raporu", "",
        f"Kopya: {info['name']}, veri kimliği `{info['data_id'][:16]}`, kod sürümü `{info['code']['commit'][:7]}`"
        + (" (kaydedilmemiş değişikliklerle)" if info["code"]["uncommitted_changes"] else ""),
        f"Dönem: {start:%d.%m.%Y} 00:00 - {cutoff:%d.%m.%Y} 23:00, Türkiye saati. Saatler teslim saatidir.", "",
        f"Çekirdek serilerin hepsi dolu olan saat: **{tr(core_ok)} / {tr(core_total)}** (%{tr(100 * core_ok / core_total)}). "
        f"Çekirdek seriler: {', '.join(core)}.", "",
        "## Seri bazında", "",
        "Eksik, dönemin tamamına göredir. Arada eksik, serinin kendi ilk ve son değeri arasındaki boşluktur. "
        "USD/TRY satırında birim saat değil hafta içi gündür.", "",
        "| Seri | İlk | Son | Beklenen | Eksik | Arada eksik | En uzun boşluk | Sıfır | En küçük | En büyük |",
        "|---|---|---|---|---|---|---|---|---|---|"]
    for r in summary:
        if r["durum"] != "var":
            lines.append(f"| {r['seri']} | {r['durum']} |  |  |  |  |  |  |  |  |")
            continue
        lines.append("| " + " | ".join([r["seri"]] + [tr(r.get(k)) for k in (
            "ilk", "son", "beklenen", "eksik", "eksik_ilk_son_arasi", "en_uzun_bosluk", "sifir", "en_kucuk", "en_buyuk")]) + " |")
    lines += ["", "## En uzun 15 boşluk", "", "| Seri | Başlangıç | Bitiş | Uzunluk |", "|---|---|---|---|"]
    lines += [f"| {s} | {tr(a)} | {tr(b)} | {tr(n)} {'gün' if kind == 'günlük' else 'saat'} |" for s, a, b, n, kind in biggest]
    lines += ["", "## Tutarlılık kontrolleri", "", "| Kontrol | Uyan saat / bakılan saat |", "|---|---|"]
    lines += [f"| {text} | {result} |" for text, result in checks]
    lines += ["", "## Okurken", "",
              "- `mart_smf_lag_features` gecikmeleri satır sayarak alır (`LAG(..., 8)`). PTF tablosunda olmayan her saat, "
              "sonraki gecikmeleri bir saat kaydırır. Eksik saatler analizde boş satır olarak tutulmalı.",
              "- Serilerin birimi, kaynağı, yayım zamanı ve uyarıları `veri_sozlugu.csv` dosyasındadır.",
              "- Aylık sayılar `kapsam_aylik.csv`, bütün boşluklar `eksik_araliklar.csv` dosyasındadır.", ""]
    (out / "kapsam_raporu.md").write_text("\n".join(lines), encoding="utf-8")
    return summary


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("snapshot", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 1))
    p.add_argument("--staging", type=Path, default=STAGING, help="dbt staging folder (default: this checkout)")
    a = p.parse_args()
    if not (a.snapshot / "snapshot.json").exists():
        raise SystemExit("This is not a frozen copy; run freeze_snapshot.py first. The live lake is never read here.")
    summary = report(a.snapshot.resolve(), a.out.resolve(), a.start, a.staging)
    print(f"{sum(r['durum'] == 'var' for r in summary)} / {len(summary)} series measured -> {a.out / 'kapsam_raporu.md'}")


if __name__ == "__main__":
    main()
