"""
smf_trainer.py — SMF Training Job (system direction classifier + price forests)
================================================================
Cadence : Weekly via Airflow — task_id: train_smf_model
Purpose : Full retraining on all historical data. Saves model artifact to LAKE_ROOT/models.
Runtime : about a minute on the laptop.

CatBoost predicts system_direction; smf_price.py turns its chances into a price and a
range. Over ten 30-day periods, 2 hours ahead, that price was 669 TL off against 702 for
"SMF = last GİP trade" and 746 for the average GİP price. At 12 hours: 768, 801 and 802.

The classifier was XGBoost until 2026-08-16, when a direct comparison against
CatBoost/LightGBM/Random Forest (src/smf_direction_model_comparison.py) showed
CatBoost with meaningfully better macro F1 (0.47 vs 0.44) and macro AUC (0.80
vs 0.75) on real backtest data — see that script's results CSV.

"""

import logging
import os
import warnings
import joblib
import numpy as np
import pandas as pd
from catboost import CatBoostClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import log_loss, accuracy_score
from sklearn.model_selection import TimeSeriesSplit

from config import MODEL_DIR, db
from smf_features import (
    build_smf_features, DIRECTION_FEATURE_COLS, DIRECTION_CLASSES,
    BlendedDirectionClassifier, OrdinalDirectionClassifier,
    ORDINAL_RANK, smf_from_gap,
)
from smf_price import GapForest

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("SMFTrainer")

MODEL_PATH                = MODEL_DIR / "smf_xgb_model.joblib"   # read by smf_inference.py
DIRECTION_IMPORTANCE_PATH = MODEL_DIR / "smf_direction_importance.csv"

# Stage 1 architecture switch (2026-08-25, ADR-09 —
# plans/09-smf-forecaster-validation-methodology.md). "plain" is the deployed,
# known-good default (single CatBoost multiclass classifier). "blend"
# (CatBoost+RF, see BlendedDirectionClassifier) was implemented and validated
# on a single window — net negative there (accuracy +0.3pt, price meaningfully
# worse) — not yet re-checked through smf_walk_forward.py. "ordinal" (two
# cumulative binary classifiers, see OrdinalDirectionClassifier) is the newest,
# targets the asymmetric-miss problem directly rather than adding another
# input signal. Default "plain" so the weekly scheduled DAG
# (epias_smf_training_weekly) keeps producing the known-good model until/
# unless someone deliberately flips this AND re-validates through the
# walk-forward harness first — without this switch, train_direction_classifier()
# would silently start deploying an unvalidated architecture change on the
# next scheduled retrain. See memory/smf_model_quality.md for the full history.
DIRECTION_ARCHITECTURE = "plain"  # "plain" | "blend" | "ordinal"

# How fast old hours lose weight. 365 instead of 90 days gave +0.8 points over ten unseen
# 30-day periods of the live data (95% range +0.2 to +1.3); 730 days gave no more.
RECENCY_HALFLIFE_DAYS = 365

_PROBA_COLS = [f"pred_proba_{c.lower()}" for c in DIRECTION_CLASSES]


# ── DATA EXTRACTION ───────────────────────────────────────────────────────────

def extract_training_data() -> pd.DataFrame:
    """Pull full history from mart_smf_lag_features (Gold layer) for training."""
    logger.info("Pulling full training data from mart_smf_lag_features...")
    query = """
        SELECT *
        FROM mart_smf_lag_features
        WHERE date IS NOT NULL
          AND smf_try IS NOT NULL
        ORDER BY date, hour
    """
    with db(read_only=True) as con:
        df = con.execute(query).df()
    logger.info(f"Pulled {len(df):,} rows ({df.memory_usage(deep=True).sum() / 1e6:.1f} MB)")

    if "datetime" in df.columns:
        df["datetime"] = pd.to_datetime(df["datetime"], utc=True).dt.tz_localize(None)
    else:
        df["datetime"] = pd.to_datetime(df["date"].astype(str)) + pd.to_timedelta(df["hour"], unit="h")

    df.set_index("datetime", inplace=True)
    df.sort_index(inplace=True)
    logger.info(f"Date range: {df.index.min()} -> {df.index.max()}")
    return df


# ── FEATURE ENGINEERING ───────────────────────────────────────────────────────

def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Build full feature set. Requires full history for lag correctness."""
    logger.info("Engineering features...")
    df = build_smf_features(df)

    nan_counts = df.isna().sum()
    nan_cols = nan_counts[nan_counts > 0]
    if not nan_cols.empty:
        logger.info(f"NaN counts before dropna:\n{nan_cols.to_string()}")

    # Drop rows where target or core lag features are NaN (warm-up window), and
    # where the direction label itself is missing (can't train without it).
    required = [c for c in ["smf_try", "ptf_try", "smf_try_lag_24h", "smf_try_lag_168h", "system_direction"]
                if c in df.columns]
    before = len(df)
    df.dropna(subset=required, inplace=True)
    logger.info(f"Dropped {before - len(df):,} NaN rows (lag warm-up / missing direction). "
                f"Training rows: {len(df):,}")
    return df


# ── SAMPLE WEIGHTING ──────────────────────────────────────────────────────────

def compute_recency_weights(index: pd.DatetimeIndex,
                             halflife_days: float = RECENCY_HALFLIFE_DAYS) -> pd.Series:
    """Weight 1 for the newest hour, half of it every `halflife_days`."""
    age_days = (index.max() - index).total_seconds() / 86400
    return pd.Series(0.5 ** (age_days / halflife_days), index=index)


def _to_float(df_slice: pd.DataFrame) -> pd.DataFrame:
    return df_slice.apply(pd.to_numeric, errors="coerce").fillna(0).astype("float64")


# ── STAGE 1: DIRECTION CLASSIFIER ─────────────────────────────────────────────

# Fixed since 2026-12-30: a 20-minute Optuna search each week scored 66.2% on four unseen
# months, these settings 66.4% with better probabilities. Chosen on five older months.
_DEFAULT_CLF_PARAMS = {
    "iterations":          500,
    "learning_rate":       0.02,
    "depth":               6,
    "l2_leaf_reg":         8.0,
    "bagging_temperature": 0.5,
    "random_strength":     0.5,
}


def _catboost_classifier(params: dict, n_classes: int) -> CatBoostClassifier:
    return CatBoostClassifier(
        **params,
        loss_function="MultiClass",
        classes_count=n_classes,
        # No class balancing: it cost about 2 points of accuracy to chase the 5% of
        # hours that are in balance, and made the probabilities too high.
        random_state=42,
        verbose=False,
    )


def _generate_oof_direction_probabilities(X: pd.DataFrame, y: np.ndarray,
                                           sample_weight: pd.Series,
                                           params: dict) -> pd.DataFrame:
    """Out-of-fold class probabilities via TimeSeriesSplit, used to pick the blend
    weight. Rows before the first fold's validation start stay NaN."""
    tscv = TimeSeriesSplit(n_splits=3)
    X_f = _to_float(X)
    n_classes = len(DIRECTION_CLASSES)

    oof = pd.DataFrame(np.nan, index=X.index, columns=_PROBA_COLS)

    for tr_idx, val_idx in tscv.split(X_f):
        m = _catboost_classifier(params, n_classes)
        m.fit(X_f.iloc[tr_idx], y[tr_idx], sample_weight=sample_weight.iloc[tr_idx])
        proba = m.predict_proba(X_f.iloc[val_idx])
        oof.iloc[val_idx] = proba

    covered = oof.dropna().shape[0]
    logger.info(f"OOF direction probabilities: {covered:,}/{len(oof):,} rows covered "
                f"(earliest rows lack preceding folds — expected).")
    return oof


# ── STAGE 1B: RANDOM FOREST (blended with CatBoost — 2026-08-25) ──────────────
# The 2026-08-24 model comparison (src/smf_direction_model_comparison.py) found
# CatBoost and Random Forest make genuinely different mistakes on this problem
# — CatBoost wins accuracy/F1, RF wins macro AUC by ~4pt — rather than RF being
# a strictly worse CatBoost. These are the same params that comparison used, no
# separate settings search for RF (keeps this a blend of two independently-good
# models, not a second full hyperparameter-tuning pass).
_DEFAULT_RF_PARAMS = dict(
    n_estimators=300, max_depth=10, min_samples_leaf=5,
    class_weight="balanced", n_jobs=-1, random_state=42,
)


def _random_forest_classifier() -> RandomForestClassifier:
    return RandomForestClassifier(**_DEFAULT_RF_PARAMS)


def _generate_oof_rf_probabilities(X: pd.DataFrame, y: np.ndarray,
                                    sample_weight: pd.Series) -> pd.DataFrame:
    """Same OOF discipline as _generate_oof_direction_probabilities(), for RF.
    Uses the identical TimeSeriesSplit(n_splits=3) over the same X, so fold
    boundaries — and therefore NaN coverage — match CatBoost's OOF frame
    exactly, which _select_blend_alpha() relies on.

    Defensive padding: TimeSeriesSplit's earliest fold trains on a much
    smaller prefix than later ones, and IN_BALANCE is rare enough historically
    (~1-2% of rows) that a fold's training slice can end up with fewer than
    all 3 classes. Unlike CatBoost (told classes_count=n_classes explicitly),
    plain RandomForestClassifier infers classes_ from what it saw, so
    predict_proba can silently return fewer than 3 columns — pad any missing
    class's column with 0 probability rather than let that misalign against
    the fixed 3-column _PROBA_COLS layout."""
    tscv = TimeSeriesSplit(n_splits=3)
    X_f = _to_float(X)
    n_classes = len(DIRECTION_CLASSES)

    oof = pd.DataFrame(np.nan, index=X.index, columns=_PROBA_COLS)

    for tr_idx, val_idx in tscv.split(X_f):
        m = _random_forest_classifier()
        m.fit(X_f.iloc[tr_idx], y[tr_idx], sample_weight=sample_weight.iloc[tr_idx])
        proba = m.predict_proba(X_f.iloc[val_idx])
        if proba.shape[1] != n_classes:
            padded = np.zeros((proba.shape[0], n_classes))
            for col_idx, cls in enumerate(m.classes_):
                padded[:, int(cls)] = proba[:, col_idx]
            proba = padded
        oof.iloc[val_idx] = proba

    covered = oof.dropna().shape[0]
    logger.info(f"OOF RF probabilities: {covered:,}/{len(oof):,} rows covered.")
    return oof


def _select_blend_alpha(cb_oof: pd.DataFrame, rf_oof: pd.DataFrame, y: np.ndarray,
                         index: pd.Index) -> tuple:
    """Grid-search the CatBoost/RF blend weight (alpha = CatBoost's share)
    that minimizes OOF log-loss — chosen from data, not guessed. Only scores
    rows both models have OOF coverage for (fold boundaries match by
    construction, so this is normally all-or-nothing per row anyway)."""
    covered = cb_oof.dropna().index.intersection(rf_oof.dropna().index)
    y_series = pd.Series(y, index=index)
    y_covered = y_series.loc[covered].values
    cb_p = cb_oof.loc[covered].values
    rf_p = rf_oof.loc[covered].values
    n_classes = cb_p.shape[1]

    best_alpha, best_loss = 1.0, float("inf")
    for alpha in np.linspace(0.0, 1.0, 11):
        blended = alpha * cb_p + (1 - alpha) * rf_p
        loss = log_loss(y_covered, blended, labels=list(range(n_classes)))
        if loss < best_loss:
            best_alpha, best_loss = float(alpha), loss

    logger.info(f"Direction blend: CatBoost weight={best_alpha:.2f} "
                f"(OOF log-loss={best_loss:.4f}, n={len(covered):,})")
    return best_alpha, best_loss


# ── STAGE 1C: ORDINAL (2 cumulative binary classifiers, blended with CatBoost
# multiclass — 2026-08-25, ADR-09 Action Item 3) ──────────────────────────────
# See OrdinalDirectionClassifier's docstring in smf_features.py for the full
# rationale. Reuses the SAME hyperparameters as the multiclass
# classifier (loss_function swapped to Logloss, classes_count dropped) rather
# than running a separate search per binary sub-model — keeps this a
# comparable-cost alternative architecture, not a second full tuning pass.

def _ordinal_binary_classifier(params: dict) -> CatBoostClassifier:
    return CatBoostClassifier(
        **params,
        loss_function="Logloss",
        auto_class_weights="Balanced",
        random_state=42,
        verbose=False,
    )


def train_direction_classifier(df: pd.DataFrame) -> tuple:
    """Returns (final_model, price_model, features, importance_df, accuracy_metrics).
    Architecture controlled by DIRECTION_ARCHITECTURE ("plain" |
    "blend" | "ordinal") — see that constant's comment above."""
    features = DIRECTION_FEATURE_COLS  # a missing column must fail, not be dropped silently
    y_raw = df["system_direction"].values
    y = pd.Categorical(y_raw, categories=DIRECTION_CLASSES).codes  # fixed encoding

    X = df[features]
    sample_weight = compute_recency_weights(df.index)

    split_date = df.index.max() - pd.Timedelta(days=30)
    train_mask = df.index < split_date
    test_mask  = ~train_mask

    X_train, y_train = X[train_mask], y[train_mask]
    X_test,  y_test  = X[test_mask],  y[test_mask]
    y_raw_train = y_raw[train_mask]
    w_train = sample_weight[train_mask]

    logger.info(f"Direction — Train: {len(X_train):,} rows | Test (last 30d): {len(X_test):,} rows | "
                f"Features: {len(features)} | Architecture: {DIRECTION_ARCHITECTURE}")

    n_classes = len(DIRECTION_CLASSES)
    alpha = None

    if DIRECTION_ARCHITECTURE == "ordinal":
        y_rank_train = np.array([ORDINAL_RANK[v] for v in y_raw_train])

        y_ge_balance = (y_rank_train >= 1).astype(int)
        y_ge_surplus = (y_rank_train >= 2).astype(int)

        m_bal = _ordinal_binary_classifier(_DEFAULT_CLF_PARAMS)
        m_bal.fit(_to_float(X_train), y_ge_balance, sample_weight=w_train)
        m_sur = _ordinal_binary_classifier(_DEFAULT_CLF_PARAMS)
        m_sur.fit(_to_float(X_train), y_ge_surplus, sample_weight=w_train)

        final_model = OrdinalDirectionClassifier(m_bal, m_sur, DIRECTION_CLASSES)
        imp_model = m_bal  # P(not deficit) importances — the primary threshold
    else:
        cb_final = _catboost_classifier(_DEFAULT_CLF_PARAMS, n_classes)
        cb_final.fit(_to_float(X_train), y_train, sample_weight=w_train)

        if DIRECTION_ARCHITECTURE == "blend":
            cb_oof = _generate_oof_direction_probabilities(X_train, y_train, w_train, _DEFAULT_CLF_PARAMS)
            rf_oof = _generate_oof_rf_probabilities(X_train, y_train, w_train)
            alpha, _ = _select_blend_alpha(cb_oof, rf_oof, y_train, X_train.index)

            rf_final = _random_forest_classifier()
            rf_final.fit(_to_float(X_train), y_train, sample_weight=w_train)

            final_model = BlendedDirectionClassifier(cb_final, rf_final, alpha)
        else:
            alpha = 1.0
            final_model = cb_final

        imp_model = cb_final

    # Held-out accuracy vs. naive "same direction as T-24h" baseline.
    test_proba = final_model.predict_proba(_to_float(X_test))
    test_pred  = test_proba.argmax(axis=1)
    acc = accuracy_score(y_test, test_pred)

    naive_lookup_ts = df.index[test_mask] - pd.Timedelta(hours=24)
    naive_direction_raw = df["system_direction"].reindex(naive_lookup_ts).values
    naive_direction_24h = pd.Categorical(naive_direction_raw, categories=DIRECTION_CLASSES).codes
    valid_naive = naive_direction_24h != -1
    naive_acc = accuracy_score(y_test[valid_naive], naive_direction_24h[valid_naive]) if valid_naive.any() else float("nan")

    # Severe-miss rate: predicted/actual land on OPPOSITE ordinal extremes
    # (deficit called surplus or vice versa) — the specific error class ADR-09's
    # ordinal architecture targets, and DUY Madde 28's asymmetric settlement
    # formula punishes hardest. Computed for every architecture (not just
    # "ordinal") so it's directly comparable across them.
    _deficit_code = list(DIRECTION_CLASSES).index("ENERGY_DEFICIT")
    _surplus_code = list(DIRECTION_CLASSES).index("ENERGY_SURPLUS")
    severe_miss_rate = float((
        ((y_test == _deficit_code) & (test_pred == _surplus_code)) |
        ((y_test == _surplus_code) & (test_pred == _deficit_code))
    ).mean())

    alpha_str = f", alpha={alpha:.2f}" if DIRECTION_ARCHITECTURE == "blend" else ""
    logger.info(f"Direction classifier ({DIRECTION_ARCHITECTURE}{alpha_str}) — "
                f"accuracy: {acc:.3f} | naive T-24h accuracy: {naive_acc:.3f} | "
                f"severe miss rate: {severe_miss_rate:.3f}")

    imp_df = pd.DataFrame({
        "col_name": features,
        "feature_importance_vals": imp_model.feature_importances_,
    }).sort_values("feature_importance_vals", ascending=False)

    # Scored above; the saved model also learns from the test month.
    # shortcut: only the deployed "plain" architecture is refit, add the others before switching to one.
    if DIRECTION_ARCHITECTURE == "plain":
        final_model.fit(_to_float(X), y, sample_weight=sample_weight)

    # Same test month for the price, against the best simple rule: SMF = last GİP trade.
    gap = df["smf_try"] - df["ptf_try"]
    price_model = GapForest().fit(_to_float(X_train), y_train, gap[train_mask], w_train)
    median = price_model.quantiles(_to_float(X_test), test_proba, np.full((len(X_test), 1), 0.5))[:, 0]
    rule = smf_from_gap(X_test["gip_last_trade_gap"].fillna(0), X_test["ptf_try"]) - X_test["ptf_try"]
    logger.info(f"Price, last 30 days: error {(gap[test_mask] - median).abs().mean():.0f} TL | "
                f"last GİP trade {(gap[test_mask] - rule).abs().mean():.0f} TL")
    price_model.fit(_to_float(X), y, gap, sample_weight)

    metrics = {
        "accuracy": acc, "naive_accuracy": naive_acc, "blend_alpha": alpha,
        "severe_miss_rate": severe_miss_rate,
    }
    return final_model, price_model, features, imp_df, metrics


# ── ARTIFACT WRITE ────────────────────────────────────────────────────────────

def _atomic_write(path, write) -> None:
    """Write to a temp name then rename, so smf_inference never loads a half-written model."""
    tmp = path.with_name(path.name + ".tmp")
    write(tmp)
    os.replace(tmp, path)
    logger.info(f"Wrote {path}")


# ── ENTRYPOINT ────────────────────────────────────────────────────────────────

def run():
    df_raw = extract_training_data()

    MIN_ROWS = 168 + (30 * 24) + 48
    if len(df_raw) < MIN_ROWS:
        logger.warning(
            f"Insufficient data: {len(df_raw):,} rows, need {MIN_ROWS:,}. "
            f"Backfill more history first. Skipping."
        )
        return

    df_engineered = engineer_features(df_raw)

    direction_model, price_model, direction_features, direction_imp, direction_metrics = \
        train_direction_classifier(df_engineered)

    logger.info(
        f"Training complete — Direction accuracy: {direction_metrics['accuracy']:.3f} "
        f"(naive: {direction_metrics['naive_accuracy']:.3f})"
    )

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    artifact = {
        "direction_model":    direction_model,
        "price_model":        price_model,
        "direction_classes":  DIRECTION_CLASSES,
        "direction_features": direction_features,
    }
    _atomic_write(MODEL_PATH, lambda p: joblib.dump(artifact, p))
    _atomic_write(DIRECTION_IMPORTANCE_PATH, lambda p: direction_imp.to_csv(p, index=False))
    logger.info("Training job complete.")


if __name__ == "__main__":
    run()
