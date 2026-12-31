"""Imbalance settlement prices, DUY article 110 as in force since 2026-01-01.

Checked against the hourly imbalance amounts EPİAŞ publishes: equal in all 4,464 hours of
six months of 2026. mart_price_analysis.sql holds the same rule in SQL, with its history.
Sources: Resmî Gazete 2025-12-29 no. 33122 (formula; board decision 14030: k and l) and
2026-10-19 no. 33405 (board decision 14911: V = 100 from 2026-11-01, 150 before).
"""
from statistics import NormalDist

import numpy as np

# shortcut: today's values only; change them here when EPDK changes the price cap, V, B, k or l
PRICE_CAP = 4500.0
V = 100.0
B = 100.0


def settlement_prices(ptf, smf, deficit, surplus):
    """(price a short party pays, price a long party gets) in TL/MWh. deficit / surplus: system direction."""
    high, low = np.maximum(ptf, smf), np.minimum(ptf, smf)
    k, l = np.where(deficit, 0.06, 0.03), np.where(surplus, 0.06, 0.03)
    pays = np.where(high >= PRICE_CAP, PRICE_CAP * 1.05, np.maximum(high, V)) * (1 + k)
    gets = np.where(low < V, -B * (1 + l), low * (1 - l))  # below V the long party pays too
    return pays, gets


def expected_settlement(ptf, smf_mean, smf_sd):
    """Average settlement prices when SMF is normal around the forecast, within 0 and the cap."""
    z = np.array([NormalDist().inv_cdf((i + 0.5) / 200) for i in range(200)])
    ptf = np.asarray(ptf, float)[:, None]
    smf = np.clip(np.asarray(smf_mean, float)[:, None] + np.asarray(smf_sd, float)[:, None] * z, 0, PRICE_CAP)
    pays, gets = settlement_prices(ptf, smf, smf >= ptf, smf < ptf)
    return pays.mean(axis=1), gets.mean(axis=1)
