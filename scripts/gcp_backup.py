"""Back up GCP before migrating off it. Usage: python scripts/gcp_backup.py inventory|export|download|verify
Steps 0-3: inventory, export BigQuery tables to GCS as Parquet, download bucket, verify.
Read-only on GCP except writing new objects under gs://epias-data-lake/export/. Deletes nothing."""
import json, sys, warnings
from pathlib import Path
warnings.filterwarnings("ignore")
from google.cloud import bigquery, storage
from google.oauth2 import service_account

# src/config.py no longer knows GCP (DuckDB migration) — this script carries its own clients.
GCP_PROJECT_ID, GCS_BUCKET = "epias-data-platform", "epias-data-lake"
_creds = service_account.Credentials.from_service_account_file(
    str(Path(__file__).resolve().parents[1] / "credentials" / "gcp-key.json"))
import pyarrow.dataset as pads

OUT = Path(r"C:\epias_backup"); OUT.mkdir(exist_ok=True)
LOCAL = OUT / "gcs" / GCS_BUCKET
EXPORT_PREFIX = "export"
step = sys.argv[1]
bq = bigquery.Client(project=GCP_PROJECT_ID, credentials=_creds)
gcs = storage.Client(project=GCP_PROJECT_ID, credentials=_creds)
bucket = gcs.bucket(GCS_BUCKET)

if step == "inventory":
    blobs = list(bucket.list_blobs())
    total = sum(b.size or 0 for b in blobs)
    by_top = {}
    for b in blobs:
        k = "/".join(b.name.split("/")[:2]); by_top[k] = by_top.get(k, 0) + (b.size or 0)
    print(f"bucket: {len(blobs)} objects, {total/1e9:.2f} GB")
    for k, v in sorted(by_top.items(), key=lambda x: -x[1])[:15]: print(f"  {v/1e6:9.1f} MB  {k}")
    inv = {}
    for ds in bq.list_datasets():
        tables = []
        for t in bq.list_tables(ds.dataset_id):
            full = bq.get_table(t.reference)
            tables.append({"id": t.table_id, "type": full.table_type, "rows": full.num_rows, "mb": round((full.num_bytes or 0)/1e6, 1)})
        inv[ds.dataset_id] = tables
        types = {}
        for t in tables: types[t["type"]] = types.get(t["type"], 0) + 1
        print(f"dataset {ds.dataset_id}: {types}, {sum(t['mb'] for t in tables):.0f} MB")
    (OUT / "bq_inventory.json").write_text(json.dumps(inv, indent=1))
    print("saved", OUT / "bq_inventory.json")

elif step == "export":
    inv = json.loads((OUT / "bq_inventory.json").read_text())
    for ds, tables in inv.items():
        for t in tables:
            dest = f"gs://{GCS_BUCKET}/{EXPORT_PREFIX}/{ds}/{t['id']}/part-*.parquet"
            if t["type"] == "TABLE":
                cfg = bigquery.ExtractJobConfig(destination_format="PARQUET", compression="SNAPPY")
                job = bq.extract_table(f"{GCP_PROJECT_ID}.{ds}.{t['id']}", dest, job_config=cfg, location="EU")
            elif t["type"] == "VIEW":
                job = bq.query(f"EXPORT DATA OPTIONS(uri='{dest}', format='PARQUET', overwrite=true) AS SELECT * FROM `{GCP_PROJECT_ID}.{ds}.{t['id']}`", location="EU")
            else:
                print(f"SKIP {t['type']:9} {ds}.{t['id']} (external: data already in bucket)"); continue
            try:
                job.result(); print(f"ok   {t['type']:9} {ds}.{t['id']}", flush=True)
            except Exception as e:
                print(f"FAIL {t['type']:9} {ds}.{t['id']}: {str(e)[:200]}", flush=True)

elif step == "download":
    from concurrent.futures import ThreadPoolExecutor, as_completed
    todo = [b for b in bucket.list_blobs() if not b.name.endswith("/")
            and not ((LOCAL / b.name).exists() and (LOCAL / b.name).stat().st_size == b.size)]  # resumable
    print(f"to download: {len(todo)}", flush=True)
    def fetch(b):
        p = LOCAL / b.name; p.parent.mkdir(parents=True, exist_ok=True)
        b.download_to_filename(str(p))
    done = failed = 0
    with ThreadPoolExecutor(32) as ex:
        for f in as_completed([ex.submit(fetch, b) for b in todo]):
            try: f.result(); done += 1
            except Exception as e: failed += 1; print("FAIL", str(e)[:150], flush=True)
            if done % 2000 == 0: print(f"  downloaded {done}", flush=True)
    print(f"downloaded {done}, failed {failed}")

elif step == "verify":
    remote = {b.name: b.size for b in bucket.list_blobs() if not b.name.endswith("/")}
    bad = [k for k, s in remote.items() if not (LOCAL / k).exists() or (LOCAL / k).stat().st_size != s]
    print(f"files: bucket={len(remote)} local_ok={len(remote)-len(bad)} missing_or_wrong_size={len(bad)}", bad[:10])
    inv = json.loads((OUT / "bq_inventory.json").read_text())
    mism = 0
    for ds, tables in inv.items():
        for t in tables:
            if t["type"] not in ("TABLE", "VIEW"): continue
            d = LOCAL / EXPORT_PREFIX / ds / t["id"]
            got = pads.dataset(str(d), format="parquet").count_rows() if d.exists() else None
            exp = t["rows"]
            ok = (got == exp) if t["type"] == "TABLE" else got is not None
            if not ok: mism += 1; print(f"  MISMATCH {ds}.{t['id']}: bq={exp} local={got}")
    print("row-count mismatches:", mism)
