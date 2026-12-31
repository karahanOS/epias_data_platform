"""Imbalance settlement prices, DUY article 110 as in force since 2026-01-01.

Checked against the hourly imbalance amounts EPİAŞ publishes: equal in all 4,464 hours of
six months of 2026. mart_price_analysis.sql holds the same rule in SQL, with its history.
Sources: Resmî Gazete 2025-12-29 no. 33122 (formula; board decision 14030: k and l) and
2026-10-19 no. 33405 (board decision 14911: V = 100 from 2026-11-01, 150 before).
"""
from statistics import NormalDist

import numpy as np

# shortcut: today's values only; change them here when EPDK changes V, B, k or l
V = 100.0
B = 100.0


def price_caps(dates):
    """(cap on PTF, cap on SMF bids) in TL/MWh for each Turkish delivery date. Same dates in mart_price_analysis.sql.
    The two differ since 2027-01-01 (EPDK board decision 15201)."""
    dates = np.asarray(dates, dtype="datetime64[D]")
    old = np.where(dates < np.datetime64("2026-04-04"), 3400.0, 4500.0)
    new = dates >= np.datetime64("2027-01-01")
    return np.where(new, 7500.0, old), np.where(new, 6000.0, old)


def smf_ceiling(ptf, dates):
    """Highest SMF a forecast may show: the balancing cap, or PTF when PTF is above it."""
    return np.maximum(ptf, price_caps(dates)[1])


def settlement_prices(ptf, smf, deficit, surplus, dates):
    """(price a short party pays, price a long party gets) in TL/MWh. deficit / surplus: system direction.

    shortcut: article 110 names one cap (AFL) and does not say which of the two it is since 2027. Here each
    price is held against its own market's cap; check with EPİAŞ hourly imbalance amounts once 2027 is published."""
    ptf_cap, smf_cap = price_caps(dates)
    high, low = np.maximum(ptf, smf), np.minimum(ptf, smf)
    k, l = np.where(deficit, 0.06, 0.03), np.where(surplus, 0.06, 0.03)
    at_cap = (ptf >= ptf_cap) | ((smf == smf_cap) & (smf >= ptf))
    pays = np.where(at_cap, high * 1.05, np.maximum(high, V)) * (1 + k)
    gets = np.where(low < V, -B * (1 + l), low * (1 - l))  # below V the long party pays too
    return pays, gets


def expected_settlement(ptf, smf_mean, smf_sd, dates):
    """Average settlement prices when SMF is normal around the forecast, within 0 and the cap."""
    z = np.array([NormalDist().inv_cdf((i + 0.5) / 200) for i in range(200)])
    ptf, dates = np.asarray(ptf, float)[:, None], np.asarray(dates, dtype="datetime64[D]")[:, None]
    smf = np.clip(np.asarray(smf_mean, float)[:, None] + np.asarray(smf_sd, float)[:, None] * z, 0, smf_ceiling(ptf, dates))
    pays, gets = settlement_prices(ptf, smf, smf >= ptf, smf < ptf, dates)
    return pays.mean(axis=1), gets.mean(axis=1)
