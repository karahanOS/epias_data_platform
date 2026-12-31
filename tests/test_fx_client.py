import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fx_client import FXClient, parse_items


ITEMS = [  # shape of a real EVDS response (2026-09-04..07)
    {"Tarih": "04-09-2026", "TP_DK_USD_A_YTL": "48.22380000", "TP_DK_EUR_A_YTL": "55.97130000"},
    {"Tarih": "05-09-2026", "TP_DK_USD_A_YTL": None, "TP_DK_EUR_A_YTL": None},
    {"Tarih": "06-09-2026", "TP_DK_USD_A_YTL": None, "TP_DK_EUR_A_YTL": None},
    {"Tarih": "07-09-2026", "TP_DK_USD_A_YTL": "48.23260000", "TP_DK_EUR_A_YTL": None},
]


def test_parse_items_skips_holidays_and_keeps_missing_eur():
    rows = parse_items(ITEMS)
    assert [r["date"] for r in rows] == ["2026-09-04", "2026-09-07"]
    assert rows[0]["usdtry"] == 48.2238 and rows[0]["eurtry"] == 55.9713
    assert rows[1]["eurtry"] is None


def test_get_usdtry_forward_fills_weekend():
    client = FXClient(api_key="dummy")
    client.get_usdtry_range = lambda s, e: parse_items(ITEMS[:3])
    (row,) = client.get_usdtry("2026-09-06")
    assert row["date"] == "2026-09-06" and row["usdtry"] == 48.2238 and row["is_ffilled"]


def test_long_range_is_split_below_evds_1000_day_cap():
    urls = []

    class Resp:
        raise_for_status = staticmethod(lambda: None)
        json = staticmethod(lambda: {"items": []})

    client = FXClient(api_key="dummy")
    client.session.get = lambda url, timeout: urls.append(url) or Resp
    client.get_usdtry_range("2023-01-01", "2026-12-26")
    ranges = [u.split("startDate=")[1].split("&type")[0] for u in urls]
    assert ranges == ["01-01-2023&endDate=31-03-2024", "01-04-2024&endDate=26-12-2026"]
