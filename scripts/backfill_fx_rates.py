"""
FX Rates Backfill
=================
TCMB EVDS'ten tarihsel USD/TRY + EUR/TRY kurlarini (tek istekte) ceker ve Silver katmanina
(gs://epias-data-lake/silver/fx_rates/year=/month=/day=) parquet olarak yazar —
gunluk Spark job'u (bronze_to_silver_fx_rates.py) ile ayni sema. Sonra
silver.fx_rates external table'ini yeniden kaydeder.

Eskiden BigQuery'ye native tablo olarak WRITE_TRUNCATE yaziyordu; bu, gunluk
pipeline'in GCS'e yazdigi Silver dosyalarini BigQuery'den gizledi (2026-07-28
sonrasi FX hic gorunmedi). Artik tek kaynak GCS.

Mevcut silver/fx_rates/ dosyalari silinmeden once backup/silver_fx_rates_<ts>/
altina kopyalanir; araliktaki tum is gunleri yeniden yazilir.

Calistir:
    python scripts/backfill_fx_rates.py --start 2025-01-01
"""
import argparse
import hashlib
import io
import logging
import os
import sys
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
logger = logging.getLogger(__name__)

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = r"C:\epias_data_platform\credentials\gcp-key.json"
sys.path.insert(0, r"C:\epias_data_platform\src")

from dotenv import load_dotenv
load_dotenv(r"C:\epias_data_platform\.env")

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import storage

from fx_client import FXClient
from load_to_bigquery import BQExternalTableManager

BUCKET = "epias-data-lake"
PREFIX = "silver/fx_rates/"

SCHEMA = pa.schema([
    ("date",         pa.date32()),
    ("usdtry",       pa.float64()),
    ("eurtry",       pa.float64()),
    ("is_ffilled",   pa.bool_()),
    ("source",       pa.string()),
    ("_record_hash", pa.string()),
])


def record_hash(row: dict) -> str:
    # Column kept for schema parity with the Spark job; nothing downstream reads it for FX.
    vals = [row["date"], row["usdtry"], row["eurtry"], row["is_ffilled"], row["source"]]
    return hashlib.md5("||".join("" if v is None else str(v) for v in vals).encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end",
                        default=(datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d"))
    args = parser.parse_args()

    rows = FXClient().get_usdtry_range(args.start, args.end)
    if not rows:
        logger.error("Hic veri cekilemedi. TCMB EVDS erisimini / TCMB_EVDS_API_KEY'i kontrol et.")
        sys.exit(1)
    missing_eur = [r["date"] for r in rows if r["eurtry"] is None]
    if missing_eur:
        logger.warning("EUR/TRY bulunamayan gunler: %s", missing_eur)
    logger.info("%d is gunu cekildi (%s -> %s)", len(rows), rows[0]["date"], rows[-1]["date"])

    bucket = storage.Client().bucket(BUCKET)
    existing = list(bucket.list_blobs(prefix=PREFIX))
    backup = f"backup/silver_fx_rates_{datetime.utcnow():%Y%m%dT%H%M%S}/"
    for b in existing:
        bucket.copy_blob(b, bucket, backup + b.name[len(PREFIX):])
    logger.info("%d mevcut dosya yedeklendi -> gs://%s/%s", len(existing), BUCKET, backup)
    for b in existing:
        b.delete()

    for r in rows:
        d = datetime.strptime(r["date"], "%Y-%m-%d").date()
        rec = {**r, "date": d, "_record_hash": record_hash({**r, "date": d})}
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([rec], schema=SCHEMA), buf)
        path = f"{PREFIX}year={d:%Y}/month={d:%m}/day={d:%d}/part-backfill.parquet"
        bucket.blob(path).upload_from_string(buf.getvalue())
    logger.info("%d Silver dosyasi yazildi.", len(rows))

    BQExternalTableManager().create_or_update_external_table("fx_rates")


if __name__ == "__main__":
    main()
