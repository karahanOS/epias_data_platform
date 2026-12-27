"""
FX Rates Backfill
=================
TCMB EVDS'ten tarihsel USD/TRY + EUR/TRY kurlarini (tek istekte) ceker, Bronze'a
backfill dosyasi olarak yazar (bronze/fx_rates/backfill_<start>_<end>.parquet) ve
Silver'i silver.py --backfill ile o dosyadan kurar — gunluk pipeline ile ayni yol.

Eskiden BigQuery'ye native tablo yaziyordu (2026-07-28 sonrasi FX'i gizledi),
sonra Silver'a elle sema kopyalayarak yazdi; ikisi de Bronze'da olmayan veri
uretiyordu.

Calistir (LAKE_ROOT ve TCMB_EVDS_API_KEY ayarli):
    python scripts/backfill_fx_rates.py --start 2023-01-01
"""
import argparse
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import duckdb  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")

import silver  # noqa: E402
from config import LAKE_ROOT, write_bronze  # noqa: E402
from fx_client import FXClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
logger = logging.getLogger(__name__)


def set_aside_xml_partitions() -> int:
    """Eski XML kaynagi Cuma kurunu Cumartesi bolumune yaziyordu (eurtry yok); EVDS
    satirlariyla ayni tarihe dusup unique testini kirar. Silmeden lake disina tasir."""
    root = Path(LAKE_ROOT) / "silver" / "fx_rates"
    if not any(root.rglob("*.parquet")):
        return 0
    files = duckdb.sql(
        f"SELECT DISTINCT filename FROM read_parquet('{root.as_posix()}/**/*.parquet', "
        "union_by_name=true, filename=true) WHERE source = 'TCMB_XML'"
    ).fetchall()
    for (f,) in files:
        target = Path(LAKE_ROOT) / "retired" / "fx_rates_xml" / Path(f).relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        Path(f).replace(target)
    return len(files)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2023-01-01")
    parser.add_argument("--end", default=(datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d"))
    args = parser.parse_args()

    rows = FXClient().get_usdtry_range(args.start, args.end)
    if not rows:
        logger.error("Hic veri cekilemedi. TCMB EVDS erisimini / TCMB_EVDS_API_KEY'i kontrol et.")
        sys.exit(1)
    missing_eur = [r["date"] for r in rows if r["eurtry"] is None]
    if missing_eur:
        logger.warning("EUR/TRY bulunamayan gunler: %s", missing_eur)
    logger.info("%d is gunu cekildi (%s -> %s)", len(rows), rows[0]["date"], rows[-1]["date"])

    path = write_bronze(rows, f"bronze/fx_rates/backfill_{args.start}_{args.end}.parquet")
    logger.info("Kenara alinan eski XML bolumu: %d", set_aside_xml_partitions())
    n = silver.run("fx_rates", "1970-01-01", backfill=True)
    logger.info("Bronze: %s | Silver: %d satir", path, n)


if __name__ == "__main__":
    main()
