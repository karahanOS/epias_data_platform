"""
silver_lookback_fix.py — corrects yesterday's SMF / system_direction / outages
once late-arriving data has landed.

Root cause (2026-08-18 investigation): SMF/system_direction hours 22-23
(Istanbul) settle at 03:00/04:00 the NEXT Istanbul day. The last hourly run
for a given `ds` executes right around that boundary — too early to catch them
(see epias_client.py's _safe_end_iso, which narrows same-day requests to
"now - 1h") — and since DATA_DELAYS["get_smf"]/["get_system_direction"] = 0
means the DAG's `ds` never revisits a past date, Bronze froze at whatever was
available in that window. Outages (2026-08-26): amendments to a filed outage
after `ds` moved on were never picked up either.

Fix: re-fetch yesterday with the same client call the hourly DAG makes, overwrite
yesterday's Bronze file, and rebuild that day's Silver partition with silver.py.
(Until 2026-12 this wrote Silver directly with hand-copied schemas, so Silver
held rows no Bronze file had — a Bronze-to-Silver rebuild silently lost them.)
"""
import logging

import pandas as pd

import silver
from config import LAKE_ROOT, bronze_frame, write_bronze

logger = logging.getLogger("SilverLookbackFix")

LOOKBACK_SOURCES = {"smf": "get_smf", "system_direction": "get_system_direction", "outages": "get_outages"}


def fix_partition(client, source: str, date_str: str) -> int:
    """Returns Silver rows written (0 when skipped)."""
    rows = getattr(client, LOOKBACK_SOURCES[source])(date_str, date_str)
    if not rows:
        logger.warning(f"{source}: API returned no rows for {date_str} — nothing to fix.")
        return 0
    existing = LAKE_ROOT / f"bronze/{source}/{date_str}.parquet"
    if existing.exists():
        n_old, n_new = len(pd.read_parquet(existing)), len(bronze_frame(rows))
        if n_new < n_old:  # an API hiccup must not shrink a good day
            logger.warning(f"{source} {date_str}: re-fetch has {n_new} rows < {n_old} in Bronze — keeping Bronze.")
            return 0
    write_bronze(rows, f"bronze/{source}/{date_str}.parquet")
    return silver.run(source, date_str)
