"""
Single source of truth for EPIAS data source configuration.

Imported by epias_dag.py (daily pipeline) and epias_backfill_dag.py.

Tuple fields: (method_name, bronze_path, allow_empty, backfill_eligible, daily_eligible)
  - backfill_eligible : include in epias_backfill_dag.py runs
  - daily_eligible    : include in epias_dag.py daily runs
"""
from __future__ import annotations  # PEP 563 — defers annotation evaluation (Python 3.8 compat)

EPIAS_SOURCES: dict[str, tuple[str, str, bool, bool, bool]] = {
    # key: (method_name, bronze_path, allow_empty, backfill_eligible, daily_eligible)
    #
    # pricing/dam_clearing/price_ind_bid: allow_empty=True since 2026-07-29.
    # These are Gün Öncesi Piyasası (day-ahead market) endpoints — EPIAS's own
    # API returns a business-logic 400 ("... saat 14 öncesinde mevcut değil")
    # for the current day's data until that day's auction/publish cutoff, and
    # epias_client.py's _post() already anticipates this exact case (matches
    # errorCode "BUS*" or "veri bulunmamaktadır") and gracefully returns
    # {"items": []} instead of raising. With allow_empty=False, that graceful
    # empty response still hit save_to_gcs_callable's hard ValueError, which
    # cascaded into silver_batch_0/1 failing and run_dbt_gold_models/
    # load_silver_to_bigquery getting marked upstream_failed — blocking the
    # ENTIRE hourly Gold refresh for every run before the publish cutoff (was
    # 7 consecutive hourly failures every single day, 2026-07-29 03:00-09:00
    # UTC, self-resolving by 10:00 UTC once EPIAS published). This pattern
    # existed long before today but was invisible until ADR-0004's
    # email_on_failure alerting started surfacing it. `smf` uses a different
    # endpoint (BPM, not day-ahead) and was NOT affected at the time — confirmed
    # via the same failing runs. UPDATE 2026-08-28: this assumption is now
    # stale. smf shares system_direction's S+5-style settlement lag (see
    # epias_client.py's _safe_end_iso), and while _safe_end_iso caps the
    # *end* of the request window, it can't manufacture rows that genuinely
    # haven't cleared settlement yet — at 00:00-01:00 UTC (~03:00-04:00 TRT)
    # none of "today" has, so get_smf legitimately returns empty. Confirmed
    # failing (save_smf_to_gcs, both tries) 2026-08-28T00:00 and T01:00 UTC —
    # see the system_direction fix (2026-08-19) for the identical mechanism.
    #
    # supply_demand: allow_empty=True added 2026-07-30, proactively — same
    # `/v1/markets/dam/*` (Gün Öncesi Piyasası) endpoint family as pricing/
    # dam_clearing/price_ind_bid above, same delay=0 same-day fetch pattern,
    # so it carries the identical "not published before ~14:00 TRT" risk even
    # though it hadn't actually failed yet as of this fix (found by auditing
    # every /v1/markets/dam/* method against EPIAS_SOURCES, not from an
    # observed failure — see the Turkish Electricity Day-Ahead Market: PTF is
    # officially announced daily at 14:00 TRT, confirmed via EPİAŞ's own
    # public documentation).
    "pricing":          ("get_ptf",                          "bronze/pricing",          True,  True,  True),
    # interim_mcp: K.PTF (itiraz-öncesi PTF) — DATA_DELAYS'te get_interim_mcp
    # için -1 (lead) tanımlı (epias_dag.py), yani her saatlik run YARININ
    # K.PTF'ini çekmeye çalışır. GÖP açık artırması kapanmadan (~14:00 TRT
    # öncesi) boş döner (allow_empty=True zaten bunu karşılıyor). Geçmiş
    # tarihlerde interim her zaman final ile birebir aynı (canlı test
    # edildi, 2026-08) — backfill'de stg_pricing'e göre fazladan bilgi
    # taşımıyor, bu yüzden backfill_eligible=False.
    "interim_mcp":      ("get_interim_mcp",                  "bronze/interim_mcp",      True,  False, True),
    "smf":              ("get_smf",                         "bronze/smf",              True,  True,  True),
    # consumption/generation/imbalance: allow_empty flipped True 2026-08-19,
    # proactively — audited against EPİAŞ Kurul Kararı 10711: consumption ~
    # row 49 "Gerçekleşen Tüketim" (Saatlik, S+2), generation ~ row 15
    # "Gerçekleşen Santral Üretimleri" (Saatlik, G+1), imbalance is the same
    # settlement-family shape. All three live-tested successfully with
    # end_date=today (2026-08-19, ~19:00 TRT) but returned an *incomplete*
    # day (23/24 hours) — unlike order_up/order_down/dpp below, which
    # returned the full 24 hours even mid-evening (their data is published
    # in advance, not built up hour-by-hour). That "grows through the day"
    # shape is exactly what made system_direction (same reasoning, same S+5
    # BPM family) legitimately return zero rows at 00:00-01:00 UTC before —
    # not tested at that exact hour for these three, but the same failure
    # mode is plausible and the fix costs nothing when it doesn't apply.
    "consumption":      ("get_realtime_consumption",        "bronze/consumption",      True,  True,  True),
    "supply_demand":    ("get_supply_demand",               "bronze/supply_demand",    True,  True,  True),
    "dam_clearing":     ("get_dam_clearing_quantity",       "bronze/dam_clearing",     True,  True,  True),
    "price_ind_bid":    ("get_price_independent_bid",       "bronze/price_ind_bid",    True,  True,  True),
    # idm_transactions/outages: allow_empty flipped True 2026-08-19, alongside
    # removing their stale delay=1 in epias_dag.py's DATA_DELAYS (see that
    # comment for the full story — re-verified against EPİAŞ Kurul Kararı
    # 10711 rows 76/24). Same safety net as smf/system_direction: protects a
    # very-early-hour run before any of today's rows exist yet from
    # hard-failing on empty.
    "idm_transactions": ("get_idm_transaction_history",     "bronze/idm_transactions", True,  True,  True),
    # order_up/order_down: audited 2026-08-19 against EPİAŞ Kurul Kararı 10711
    # row 3 ("DGP Talimatları", Saatlik, G+1) — deliberately left
    # allow_empty=False despite the G+1 label. Live-tested with end_date=today
    # and got the FULL 24 hours back immediately (unlike
    # consumption/generation/imbalance above, which came back short by one
    # hour, i.e. still filling in through the day) — so this data is
    # published in advance, not built up hour-by-hour, and shouldn't ever be
    # empty for a valid same-day request. Keeping allow_empty=False here on
    # purpose so a genuine future failure still alerts instead of being
    # silently swallowed.
    "order_up":         ("get_order_summary_up",            "bronze/order_up",         False, True,  True),
    "order_down":       ("get_order_summary_down",          "bronze/order_down",       False, True,  True),
    # system_direction: allow_empty=True added 2026-08-19. Same /v1/markets/bpm/*
    # family and same S+5-style settlement lag as smf (see epias_client.py's
    # _safe_end_iso), but unlike smf this one does go empty in practice: at
    # 00:00-01:00 UTC (~03:00-04:00 TRT), none of "today" has cleared S+5 yet,
    # so get_system_direction legitimately returns zero rows for the whole
    # requested window. With allow_empty=False that hit save_to_gcs_callable's
    # hard ValueError every time — confirmed failing on 2026-08-10, 08-11, and
    # 08-15 (the last time on both the 00:00 and 01:00 UTC runs). The separate
    # smf_lookback_silver_fix_callable task self-heals yesterday's late-hour
    # Silver gap; it doesn't touch this same-day Bronze-fetch-time emptiness.
    "system_direction": ("get_system_direction",            "bronze/system_direction", True,  True,  True),
    # dpp/aic: same "full 24 hours back immediately, published in advance"
    # reasoning as order_up/order_down above (dpp = row 13/14 KUDÜP-family,
    # G-1; aic already has its own ADR-0006 LOOKAHEAD_DAYS fix). Deliberately
    # left allow_empty=False.
    "dpp":              ("get_dpp",                         "bronze/dpp",              False, True,  True),
    "aic":              ("get_aic",                         "bronze/aic",              False, True,  True),
    "imbalance":        ("get_imbalance_quantity",          "bronze/imbalance",        True,  True,  True),
    "res_forecast":     ("get_res_generation_and_forecast", "bronze/res_forecast",     False, True,  True),
    "generation":       ("get_realtime_generation",         "bronze/generation",       True,  True,  True),
    "load_estimation":  ("get_load_estimation_plan",        "bronze/load_estimation",  False, True,  True),
    "outages":          ("get_outages",                     "bronze/outages",          True,  True,  True),
    "dams":             ("get_dams",                        "bronze/dams",             False, True,  True),
    # Stopped 2026-12-20 (daily_eligible=False): nothing in Gold or the dashboard reads
    # them. Existing Silver data is kept; flip back to True to resume ingestion.
    "injection":        ("get_injection_quantity",          "bronze/injection",        True,  False, False),
    "uevcb_list":       ("get_uevcb_list",                  "bronze/uevcb_list",       True,  False, False),
    # unlicensed: backfill_eligible flipped True 2026-07-30. This source is
    # published monthly (~35-day lag per get_unlicensed_generation()'s own
    # docstring), and the daily pipeline's single-day T-35 rolling window
    # structurally misses most days (only catches a date if it happens to
    # land exactly on/after that month's settlement). A periodic full-range
    # historical backfill (which derives partitions from the actual date in
    # the data, not from the requested ds) is the only way to catch up —
    # re-run `epias_historical_backfill` scoped to "unlicensed" periodically
    # (e.g. monthly) until this gets a proper recurring catch-up mechanism.
    # allow_empty flipped True 2026-07-30 too: the most recent 1-2 months are
    # legitimately not settled/published yet at any given backfill time (same
    # "not published yet" shape as the day-ahead-market allow_empty fix
    # earlier today), so a strict raise-on-empty here would permanently fail
    # the tail end of every historical backfill run.
    "unlicensed":       ("get_unlicensed_generation",       "bronze/unlicensed",       True,  True,  True),
    # static reference data: runs daily but not backfilled (no date dimension)
    "participants":     ("get_market_participants",         "bronze/participants",     True,  False, True),
    # backfill-only: not yet promoted to daily pipeline
    "sbfgp":            ("get_sbfgp",                       "bronze/sbfgp",            False, True,  False),
    # dam_clearing_by_org: ADR-0007 Faz 1 (plans/07-company-level-market-activity-kgup.md).
    # Şirket bazlı GÖP eşleşme miktarı (matchedBids/matchedOffers). GİP'te
    # organizasyon atfı hiç yok (canlı doğrulandı) ama GÖP'te clearing-quantity
    # organizationId filtresi destekliyor — tek eksik roster'ı, ki onu da
    # clearing-quantity-organization-list veriyor. Bulk endpoint YOK: roster'daki
    # HER organizasyon için ayrı bir POST demek (canlı testte 1629 organizasyon,
    # ~20 dakika/gün @ ~80 req/dk limiti).
    #
    # ⚠️  daily_eligible=False BİLEREK: bu flag'in adı yanıltıcı — epias_dag.py'de
    # "daily_eligible=True" olan HER kaynak, ALL_SOURCES üzerinden asıl hourly
    # (schedule_interval="0 * * * *") pipeline'ın HER çalışmasına giriyor, günde
    # bir kez değil (bkz. epias_dag.py:236 ALL_SOURCES = {... if v[4]}). Bu kaynağı
    # oraya koymak 20 dakikalık işi saatte bir tekrarlamak, yani günde ~8 saat API
    # çağrısı ve muhtemelen üst üste binen DAG run'ları demek olurdu (aynı sınıf
    # hata epias_ptf_training_weekly.py'nin ayrılma gerekçesiyle — bkz. o dosyanın
    # docstring'i). Bunun yerine dedicated bir günlük DAG kullanılıyor:
    # dags/epias_gop_company_activity_dag.py (schedule_interval="30 11 * * *",
    # yani ~14:30 TRT — GÖP açık artırması kapandıktan sonra). Bu dict girdisi
    # sadece method_name/gcs_path için tek doğru kaynak (DRY) olarak burada duruyor.
    # backfill_eligible=False: N gün × 1629 org backfill maliyeti aşırı; geriye
    # dönük doldurma gerekirse ayrı, hız sınırlı bir script ile yapılmalı.
    "dam_clearing_by_org": ("get_dam_clearing_quantity_by_organization", "bronze/dam_clearing_by_org", True, False, False),
    # kgup_bulk_by_org: ADR-0007 Faz 2 (plans/07-company-level-market-activity-kgup.md).
    # Şirket + UEVÇB bazlı KGÜP (üretim planı) — organization-list (706 org) ->
    # uevcb-list-bulk (~1900 UEVÇB) -> dpp-bulk, hepsi get_kgup_bulk_by_organization()
    # içinde. Faz 1'in (dam_clearing_by_org) 1629-çağrılık, ~20 dakikalık maliyetinin
    # AKSİNE bu kaynak canlı testte ~10 batched API çağrısı, birkaç saniye sürdü —
    # bu yüzden dedicated bir DAG'a gerek yok, mevcut `dpp` kaynağıyla aynı emsal
    # üzerinden doğrudan hourly ALL_SOURCES loop'una eklendi (daily_eligible=True
    # burada gerçekten güvenli, Faz 1'deki gibi değil).
    # allow_empty=True: dpp/dam_clearing ile aynı /v1/generation, /v1/markets/dam
    # ailesi karakteri — 14:00 TRT öncesi günün KGÜP'ü henüz kesinleşmemiş olabilir.
    "kgup_bulk_by_org":   ("get_kgup_bulk_by_organization",   "bronze/kgup_bulk_by_org",   True,  False, True),
}

# SMF-first split (2026-12-20): only these sources feed the SMF forecaster's feature
# marts (mart_smf_lag_features / mart_smf_forward_features / mart_supply_shock_index /
# mart_ptf_realized), so only they run in the hourly DAG. Every other daily_eligible
# source (plus weather and fx_rates) runs once a day in epias_daily_pipeline.
SMF_HOURLY_SOURCES: frozenset = frozenset({
    "smf", "system_direction", "pricing", "interim_mcp", "load_estimation",
    "res_forecast", "aic", "outages", "order_up", "order_down", "imbalance",
})

# dbt selection for the hourly run: the SMF marts and everything upstream of them.
# The daily DAG runs a full `dbt build`.
SMF_DBT_SELECT: list[str] = [
    "+mart_smf_realized", "+mart_smf_lag_features", "+mart_smf_forward_features",
    "+mart_ptf_realized", "+mart_supply_shock_index",
]
# Models in that lineage fed ONLY by daily sources — no new data hourly, so the
# hourly run skips them; the daily full build refreshes them. Recompute if
# SMF_HOURLY_SOURCES or the SMF marts' inputs change.
SMF_DBT_EXCLUDE_DAILY_ONLY: list[str] = [
    "stg_dam_clearing", "stg_fx_rates", "stg_generation", "stg_idm_transactions",
    "mart_gip_company_activity", "stg_load_vs_actual",
    "stg_weather",
]

# Models excluded from dbt runs while their Silver backfill is incomplete.
# Remove a model from this list once its backfill is complete and dbt builds cleanly.
#
# Status as of 2026-07-29:
#   stg_dpp          ✅ UNBLOCKED — the "Hive partition schema mismatch" was gone by the
#                        time this was re-investigated (fixed incidentally by an external
#                        table re-registration run during an unrelated backfill). The
#                        model itself was still missing a dedup step every sibling hourly
#                        model already has — added the same cross-Hive-partition-boundary
#                        QUALIFY/ROW_NUMBER self-heal (6 duplicate (date,hour) rows found
#                        at hours 00/01/02, the usual UTC-vs-Turkish-local-day pattern).
#                        Verified: dbt full-refresh + all 4 schema.yml tests pass clean.
#                        Removed stg_dpp from this list.
#   stg_res_forecast ✅ Gold  has 73 803 rows  — UNBLOCKED, removed from list (earlier)
#   stg_sbfgp        ❌ Silver table not found  — still excluded
#   stg_order_down   ✅ UNBLOCKED — the stale-partition issue documented here turned out
#                        to be a much broader Silver-wide duplication (all 526 days,
#                        2-3.6x) plus a nanosecond-timestamp precision bug affecting
#                        every file, not just the one flagged day. Fixed via a full
#                        dedup + timestamp-precision rewrite of the whole table.
#                        `mart_ml_features`/`mart_ptf_lag_features` also needed
#                        `stg_load_vs_actual` (consumption) deduped the same way, and a
#                        `CAST(... AS NUMERIC)` in stg_imbalance.sql fixed to FLOAT64
#                        (BigQuery NUMERIC -> pandas Decimal/object breaks XGBoost).
#                        Verified: dbt full-refresh of the whole chain succeeds, and
#                        ptf_hourly_inference runs and predicts successfully. Removed
#                        stg_order_down + its 7 downstream models from this list.
#   mart_production_plan → still excluded; needs stg_dpp + stg_sbfgp backfills, unrelated
#                        to the stg_order_down fix above
DBT_EXCLUDE_PENDING_BACKFILL: list[str] = [
    "stg_sbfgp",
    "mart_production_plan",
]


# ── SILVER (DuckDB, src/silver.py) ──────────────────────────────────────────────
# Every task that writes the lake (Silver partition swaps) or epias.duckdb (dbt,
# ML) runs in this 1-slot pool: DuckDB allows one writer process, and the hourly
# and daily DAGs must not swap a Silver partition while the other's dbt reads it.
# Create once: `airflow pools set lake 1 "lake + epias.duckdb writers"`.
LAKE_POOL = "lake"


def make_silver_task(task_id: str, sources: list, ds: str, backfill: bool = False):
    """Bronze -> Silver for several sources in one process (src/silver.py)."""
    # Lazy import keeps this module importable without Airflow (e.g. in unit tests).
    from airflow.operators.bash import BashOperator
    return BashOperator(
        task_id=task_id,
        bash_command=(f"python /opt/airflow/src/silver.py {ds} --sources={','.join(sources)}"
                      + (" --backfill" if backfill else "")),
        pool=LAKE_POOL,
        # One source's Bronze fetch failing must not skip the other sources' Silver:
        # silver.py skips a missing Bronze file per source and still exits non-zero
        # if any source actually failed.
        trigger_rule="all_done",
    )
