"""
fx_client.py — TCMB EVDS USD/TRY + EUR/TRY Kur Istemcisi
==========================================================
TCMB EVDS web servisinden resmi doviz alis kurlarini ceker
(TP.DK.USD.A.YTL, TP.DK.EUR.A.YTL).

Endpoint: https://evds3.tcmb.gov.tr/igmevdsms-dis/series=...&startDate=DD-MM-YYYY&endDate=...&type=json
API key HTTP header'inda ("key") gider — URL parametresi degil. Key: TCMB_EVDS_API_KEY (.env).

Tarih semantigi (2026-12-20): EVDS bir kuru UYGULANDIGI gune yazar. D gunu 15:30'da
ilan edilen kur EVDS'te D+1'e (bir sonraki is gunune) aittir; eski XML kaynagi ise
ilan gunune (D) yaziyordu. EVDS tarihlemesi saatlik feature join'lerinde sizinti
yapmaz: D tarihli kur, D'nin 00:00'inda zaten ilan edilmistir.
Hafta sonu / tatil: EVDS satiri doner ama degerler null.
"""
from __future__ import annotations  # PEP 585/604 type hints (list[dict], X | None) need this on Python 3.8

import logging
import os
from datetime import datetime, timedelta

import requests

logger = logging.getLogger(__name__)

_EVDS_BASE = "https://evds3.tcmb.gov.tr/igmevdsms-dis"
_SERIES = {"usdtry": "TP.DK.USD.A.YTL", "eurtry": "TP.DK.EUR.A.YTL"}


def parse_items(items: list[dict]) -> list[dict]:
    """EVDS 'items' -> [{date, usdtry, eurtry, is_ffilled, source}], null (tatil) satirlari atlanir."""
    rows = []
    for it in items:
        vals = {col: it.get(code.replace(".", "_")) for col, code in _SERIES.items()}
        if vals["usdtry"] is None:
            continue
        rows.append({
            "date":       datetime.strptime(it["Tarih"], "%d-%m-%Y").strftime("%Y-%m-%d"),
            "usdtry":     float(vals["usdtry"]),
            "eurtry":     float(vals["eurtry"]) if vals["eurtry"] is not None else None,
            "is_ffilled": False,
            "source":     "TCMB_EVDS",
        })
    return rows


class FXClient:
    def __init__(self, api_key: str | None = None):
        api_key = api_key or os.getenv("TCMB_EVDS_API_KEY")
        if not api_key:
            raise RuntimeError("TCMB_EVDS_API_KEY tanimli degil (.env).")
        self.session = requests.Session()
        self.session.headers.update({"key": api_key, "User-Agent": "epias-data-platform/1.0"})

    def get_usdtry(self, date: str) -> list[dict]:
        """
        Verilen tarih (YYYY-MM-DD) icin kurlari doner. Tatil/hafta sonu -> en yakin
        onceki is gununun kuru, is_ffilled=True. Tek elemanli liste ya da [].
        """
        start = (datetime.strptime(date, "%Y-%m-%d") - timedelta(days=10)).strftime("%Y-%m-%d")
        rows = self.get_usdtry_range(start, date)
        if not rows:
            logger.error("EVDS: %s icin son 10 gunde kur bulunamadi.", date)
            return []
        last = rows[-1]
        return [{**last, "date": date, "is_ffilled": last["date"] != date}]

    def get_usdtry_range(self, start: str, end: str) -> list[dict]:
        """Tarih araligindaki tum is-gunu kurlari (USD + EUR)."""
        # EVDS sessizce yalnizca son 1000 gunu doner, bu yuzden uzun aralik parcalanir.
        cut = datetime.strptime(end, "%Y-%m-%d") - timedelta(days=999)
        if datetime.strptime(start, "%Y-%m-%d") < cut:
            before = (cut - timedelta(days=1)).strftime("%Y-%m-%d")
            return self.get_usdtry_range(start, before) + self.get_usdtry_range(cut.strftime("%Y-%m-%d"), end)

        fmt = lambda d: datetime.strptime(d, "%Y-%m-%d").strftime("%d-%m-%Y")
        url = (f"{_EVDS_BASE}/series={'-'.join(_SERIES.values())}"
               f"&startDate={fmt(start)}&endDate={fmt(end)}&type=json")
        resp = self.session.get(url, timeout=60)
        resp.raise_for_status()
        return parse_items(resp.json().get("items", []))


if __name__ == "__main__":
    import json
    from dotenv import load_dotenv
    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(FXClient().get_usdtry("2026-09-06"), indent=2))
