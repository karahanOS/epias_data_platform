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

from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")

import silver  # noqa: E402
from config import write_bronze  # noqa: E402
from fx_client import FXClient  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
logger = logging.getLogger(__name__)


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
    n = silver.run("fx_rates", "1970-01-01", backfill=True)
    logger.info("Bronze: %s | Silver: %d satir", path, n)


if __name__ == "__main__":
    main()
