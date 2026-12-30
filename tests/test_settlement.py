import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from settlement import expected_settlement, settlement_prices  # noqa: E402


def test_article_110_cases():
    # deficit, surplus, balanced, PTF at the cap in a surplus hour, SMF below V
    pays, gets = settlement_prices(
        np.array([2000.0, 2000, 2000, 4500, 1000]), np.array([3000.0, 1000, 2000, 2000, 0]),
        np.array([True, False, False, False, False]), np.array([False, True, False, True, True]))
    assert pays.round(3).tolist() == [3180, 2060, 2060, 4866.75, 1030]
    assert gets.round(3).tolist() == [1940, 940, 1940, 1880, -106]


def test_expected_equals_the_plain_price_when_the_forecast_is_certain():
    pays, gets = expected_settlement([2000.0], [3000.0], [0.0])
    assert (pays.round(3), gets.round(3)) == ([3180], [1940])
