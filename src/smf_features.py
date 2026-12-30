"""
smf_features.py — Shared SMF feature engineering

Called by both smf_trainer.py (full history) and smf_inference.py (single/batch
rows). Mirrors ptf_features.py's structure and conventions closely — see that
file for the calendar/renewable/supply-shock feature rationale, which is
identical here.

"""

import numpy as np
import pandas as pd

# ── Ordinal rank order (2026-08-25, ADR-09 Action Item 3) ─────────────────────
# The true deficit-to-surplus ordering — NOT the same as DIRECTION_CLASSES'
# own order below (["ENERGY_DEFICIT", "ENERGY_SURPLUS", "IN_BALANCE"], fixed
# for backward joblib/BQ column-name compatibility). ORDINAL_RANK is what the
# cumulative-binary ordinal classifier (see OrdinalDirectionClassifier) is
# actually built on.
ORDINAL_RANK = {"ENERGY_DEFICIT": 0, "IN_BALANCE": 1, "ENERGY_SURPLUS": 2}
_ORDINAL_ORDER = ["ENERGY_DEFICIT", "IN_BALANCE", "ENERGY_SURPLUS"]

_DIRECTION_VALUES = ["ENERGY_DEFICIT", "ENERGY_SURPLUS", "IN_BALANCE"]


def smf_from_gap(gap, ptf):
    """SMF forecast from a gap to PTF. SMF cannot go below the 0 TL floor."""
    return np.maximum(np.asarray(gap) + np.asarray(ptf), 0)


def build_smf_features(df: pd.DataFrame) -> pd.DataFrame:
    """Adds the hour of day in Turkey time as a circle, for training and inference.
    Expects a naive UTC DatetimeIndex. Every other input comes from the Gold marts."""
    df = df.copy()
    angle = 2 * np.pi * (df.index + pd.Timedelta(hours=3)).hour / 24  # no DST since 2016
    df["hour_sin"], df["hour_cos"] = np.sin(angle), np.cos(angle)
    return df


# ── Canonical feature lists ────────────────────────────────────────────────────
# Order is fixed so joblib-serialised models stay compatible across retrains.
# 2026-12-30: cut from 48 candidates to 24 (ramps and temperature came later). Each one was shuffled on 5 unseen months;
# those that helped no more than a column of random numbers went out (weekday, month,
# holiday, outages, SMF and direction of the last hours, rolling SMF averages...).
# Accuracy on 5 later months stayed the same (67.4% against 67.7%).
DIRECTION_FEATURE_COLS = [
    "hour_sin",
    "hour_cos",

    # Day-ahead: price and load forecast. Load / available capacity is left out: EPİAŞ revises
    # the capacity later and keeps only the last value, so history knew more than the live run.
    "ptf_try",
    "forecasted_load_mwh",

    # Change from the hour before and to the hour after (+0.8 points of accuracy 2h ahead)
    "ptf_ramp",
    "ptf_ramp_next",
    "load_ramp",
    "load_ramp_next",

    # Temperature forecast by 24h before, and its change from the day before
    "temperature_forecast_c",
    "temperature_change_24h",

    # Same hour last week / the last settled day
    "smf_try_lag_168h",
    "arb_score_lag24",
    "yal_lag24",
    "yat_lag24",
    "net_dgp_lag24",

    # Known 2 hours before delivery, see mart_smf_market_signals.
    # Intraday (GİP) price of this hour and of the hour before, against PTF:
    "gip_ptf_gap",
    "gip_last_gap",
    "gip_momentum",
    "gip_price_sd",
    "gip_prev_hour_gap",
    # its last 15 minutes and last trade before the forecast (-11 TL of price error 2h ahead)
    "gip_15min_gap",
    "gip_15min_move",
    "gip_last_trade_gap",
    "gip_15min_share",
    # consumption minus forecast:
    "load_surprise_last",
    "load_surprise_24h",
    # generation minus plan:
    "supply_gap_total",
    "supply_gap_24h",
    "supply_gap_wind",
    "supply_gap_river",
    "supply_gap_dam",
    "supply_gap_gas",
    "supply_gap_solar_vs_yesterday",
]

# Fixed class order for the direction classifier — must match the label
# encoding used consistently across training and inference.
DIRECTION_CLASSES = _DIRECTION_VALUES


class BlendedDirectionClassifier:
    """Weighted-average blend of two fitted classifiers' predict_proba output
    (2026-08-25, Stage 1 direction) — the blend weight (`alpha`, CatBoost's
    share) is chosen in smf_trainer.py via out-of-fold log-loss, not guessed,
    per the 2026-08-24 model comparison showing CatBoost and Random Forest
    make genuinely different mistakes (CatBoost better accuracy/F1, RF better
    macro AUC). Lives here rather than in smf_trainer.py so smf_inference.py
    (which only imports smf_features, not smf_trainer) can unpickle a model
    artifact containing one of these without a new import — the joblib
    artifact's `direction_model` value can be either a bare classifier or one
    of these; smf_inference.py's `_predict_both_stages()` only ever calls
    `.predict_proba()`, so it doesn't need to know which."""

    def __init__(self, model_a, model_b, alpha: float):
        self.model_a = model_a
        self.model_b = model_b
        self.alpha = alpha

    def predict_proba(self, X):
        return (self.alpha * self.model_a.predict_proba(X)
                + (1 - self.alpha) * self.model_b.predict_proba(X))


def ordinal_cumulative_to_class_proba(p_ge_balance, p_ge_surplus, direction_classes):
    """Converts two cumulative probabilities — P(rank >= IN_BALANCE) and
    P(rank >= ENERGY_SURPLUS) — into the 3 class probabilities, reordered into
    `direction_classes`'s own column order. Shared by OrdinalDirectionClassifier
    and smf_trainer.py's OOF generator so there's one definition of the
    ordinal decode, not two that could drift apart.

    Monotonicity isn't guaranteed since the two binary models are fit
    independently — p_ge_surplus is clipped to never exceed p_ge_balance
    before differencing, otherwise IN_BALANCE's derived probability could go
    negative."""
    p_ge_surplus = np.minimum(p_ge_surplus, p_ge_balance)
    p_deficit = 1 - p_ge_balance
    p_balance = p_ge_balance - p_ge_surplus
    p_surplus = p_ge_surplus

    ordinal_proba = np.column_stack([p_deficit, p_balance, p_surplus])
    col_order = [_ORDINAL_ORDER.index(c) for c in direction_classes]
    return ordinal_proba[:, col_order]


class OrdinalDirectionClassifier:
    """Two cumulative binary classifiers (proportional-odds / ordinal
    regression), instead of one unordered 3-way softmax — 2026-08-25, ADR-09
    Action Item 3 (plans/09-smf-forecaster-validation-methodology.md). The
    direction classes have a real order (ENERGY_DEFICIT < IN_BALANCE <
    ENERGY_SURPLUS) that plain MultiClass loss doesn't know about: predicting
    deficit when the truth is surplus costs exactly the same as predicting
    deficit when the truth is balance under that loss, even though the former
    is the miss DUY Madde 28's asymmetric settlement formula punishes hardest
    (the same Jensen's-inequality concern already on record in ADR-08).

    model_ge_balance predicts P(rank >= IN_BALANCE, i.e. NOT deficit).
    model_ge_surplus predicts P(rank >= ENERGY_SURPLUS, i.e. IS surplus).
    predict_proba() decodes these back into the 3 class probabilities, in
    DIRECTION_CLASSES order, so every downstream consumer (Stage 2,
    smf_inference.py, the BQ proba_* columns) sees the exact same interface a
    plain multiclass classifier would produce — the ordinal structure is
    entirely internal to how this wrapper is built."""

    def __init__(self, model_ge_balance, model_ge_surplus, direction_classes):
        self.model_ge_balance = model_ge_balance
        self.model_ge_surplus = model_ge_surplus
        self.direction_classes = direction_classes

    def predict_proba(self, X):
        p_ge_balance = self.model_ge_balance.predict_proba(X)[:, 1]
        p_ge_surplus = self.model_ge_surplus.predict_proba(X)[:, 1]
        return ordinal_cumulative_to_class_proba(p_ge_balance, p_ge_surplus, self.direction_classes)
