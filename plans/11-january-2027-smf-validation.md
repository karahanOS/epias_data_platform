# 11: January 2027 live validation of the SMF model

**Status:** Running. The rules were written on 2027-01-01 (Turkey time), before any January SMF was published.

## Question

Does the live model beat simple rules on hours nobody had seen when it was built? Earlier numbers come from
months that were also used to choose its inputs, so they may be too good.

## What is frozen

- **Model:** `smf_xgb_model.joblib`, trained 2026-12-30 18:13 (Turkey time), SHA-256
  `637dc6a21f4512af29279448679f502e8f7b72eaa7261b16f45df4bf2a82666a`. Copy: `C:/epias_lake/models.frozen-2027-01/`.
- **Code:** `c2b5c99` on `migrate/duckdb`. `src/`, `dags/` and the dbt models are identical to `main` at `40c1df6`.
- **Weekly training** (`epias_smf_training_weekly`) is paused, so the live model is the frozen model. The backtest
  also kept each model for 30 days without retraining.
- Until the end of January nothing that changes a forecast goes live: inputs, SQL, training or inference code.
  If a fix cannot wait, write its date below and score the hours before and after it separately.

## Data

- `gold_smf_forward_snapshot`: one row per hour, saved by the hourly run about 1 h 50 min before delivery, inserted
  once and never updated by the code.
- Delivery hours 2027-01-01 01:00 to 2027-01-31 23:00, 743 hours. 00:00 is left out: it was forecast with the old
  4,500 TL cap, before the new caps went live.
- Hours without a row (computer off, EPİAŞ outage) are counted and never filled in afterwards.
- Rows saved less than 1 hour ahead are left out, because GİP trading for that hour had closed.

## Measures

| | Main comparison | Also reported |
|---|---|---|
| Direction: share of hours right | last GİP trade above PTF = deficit, otherwise surplus | direction of the same hour yesterday |
| Price: mean absolute error, TL/MWh | SMF = last GİP trade | average GİP price, PTF |

Also reported: bias, how often the 80% range holds, and the error in hours with PTF above 4,500 TL (prices the model
never saw in training). Every rule uses only what was known when the forecast was saved.

## Decision rule

95% range of (model minus rule), drawing blocks of 3 days.

- **Better:** the whole range is on the model's side.
- **Not shown:** the range includes zero. This is not proof that they are equal.
- **Worse:** the whole range is on the rule's side.

Direction and price are judged separately. The script runs once for the verdict, after the last January SMF is
published (1 February). Looking earlier is fine for spotting faults, not for changing the model or these rules.

## What to expect

Four 30-day periods (September to December 2026, 2,880 hours), each trained only on earlier hours. The ranges are for
a single 31-day month:

| Model minus rule | Average | 95% range |
|---|---|---|
| Direction, last GİP trade (model 68.1%, rule 61.3%) | +6.7 points | +2.8 .. +12.0 |
| Direction, same hour yesterday (55.1%) | +13.0 points | +7.0 .. +19.4 |
| Price, last GİP trade (631 against 676 TL) | -45 TL | -69 .. -23 |

These months helped choose the inputs. If the real gain is about half as large, one month may not show it.

## Score

    python scripts/score_smf_january.py

## Changes during January

None.
