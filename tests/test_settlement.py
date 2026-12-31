import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from settlement import expected_settlement, price_caps, settlement_prices, smf_ceiling  # noqa: E402


def test_article_110_cases():
    # deficit, surplus, balanced, PTF at the cap in a surplus hour, SMF below V
    pays, gets = settlement_prices(
        np.array([2000.0, 2000, 2000, 4500, 1000]), np.array([3000.0, 1000, 2000, 2000, 0]),
        np.array([True, False, False, False, False]), np.array([False, True, False, True, True]), ["2026-12-31"] * 5)
    assert pays.round(3).tolist() == [3180, 2060, 2060, 4866.75, 1030]
    assert gets.round(3).tolist() == [1940, 940, 1940, 1880, -106]


def test_expected_equals_the_plain_price_when_the_forecast_is_certain():
    pays, gets = expected_settlement([2000.0], [3000.0], [0.0], ["2026-12-31"])
    assert (pays.round(3), gets.round(3)) == ([3180], [1940])


def test_caps_change_with_the_delivery_date():
    ptf_cap, smf_cap = price_caps(["2026-04-03", "2026-12-31", "2027-01-01"])
    assert (ptf_cap.tolist(), smf_cap.tolist()) == ([3400, 4500, 7500], [3400, 4500, 6000])


def test_2027_each_price_is_held_against_its_own_cap():
    # PTF at its cap, SMF at its cap, PTF between the two caps, 4500 is an ordinary price now
    pays, _ = settlement_prices(
        np.array([7500.0, 3000, 6500, 4500]), np.array([5000.0, 6000, 6000, 4000]),
        np.array([True] * 4), np.array([False] * 4), ["2027-01-01"] * 4)
    assert pays.round(3).tolist() == [8347.5, 6678, 6890, 4770]


def test_smf_ceiling_never_goes_below_ptf():
    assert smf_ceiling(np.array([3000.0, 7000]), ["2027-01-01"] * 2).tolist() == [6000, 7000]
