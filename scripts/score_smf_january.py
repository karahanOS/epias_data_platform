"""Score the frozen SMF model's January 2027 live forecasts. Rules: plans/11-january-2027-smf-validation.md.

    python scripts/score_smf_january.py [parquet folder] [first hour] [end hour, not included]
"""
import sys

import duckdb
import numpy as np

FOLDER, START, END = (sys.argv[1:] + ["C:/epias_lake/dashboard", "2027-01-01 01:00", "2027-02-01 00:00"][len(sys.argv) - 1:])[:3]


def month_range(day_means, draws=5000, block=3):
    """95% range of the mean, drawing blocks of 3 days: neighbouring hours and days are alike."""
    d = np.asarray(day_means)
    first = np.random.default_rng(0).integers(0, len(d) - block + 1, (draws, -(-len(d) // block)))
    means = np.concatenate([d[first + i] for i in range(block)], axis=1)[:, :len(d)].mean(axis=1)
    return np.percentile(means, [2.5, 97.5])


def main():
    con = duckdb.connect()
    df = con.execute(f"""
        SELECT f.*, a.smf_try, d.system_direction AS actual, p.ptf_try, y.system_direction AS yesterday
        FROM '{FOLDER}/gold_smf_forward_snapshot.parquet' f
        JOIN '{FOLDER}/mart_smf_realized.parquet' a ON a.date = f.predicted_date AND a.hour = f.hour
        JOIN '{FOLDER}/stg_system_direction.parquet' d ON d.date = f.predicted_date AND d.hour = f.hour
        JOIN '{FOLDER}/mart_ptf_realized.parquet' p ON p.date = f.predicted_date AND p.hour = f.hour
        LEFT JOIN '{FOLDER}/stg_system_direction.parquet' y ON y.date = f.predicted_date - 1 AND y.hour = f.hour
        WHERE f.predicted_date + to_hours(f.hour) >= TIMESTAMP '{START}'
          AND f.predicted_date + to_hours(f.hour) < TIMESTAMP '{END}'
        ORDER BY f.predicted_date, f.hour
    """).df()
    expected = con.execute(f"SELECT date_diff('hour', TIMESTAMP '{START}', TIMESTAMP '{END}')").fetchone()[0]
    late = df["lead_hours_at_snapshot"] < 1  # GİP already closed
    print(f"{expected} hours, {len(df)} with a forecast and a result, {late.sum()} of them left out (saved under 1 hour ahead)")
    df = df[~late]

    actual = df["actual"]
    gip_direction = np.where(df["last_trade_smf"] > df["ptf_try"], "ENERGY_DEFICIT", "ENERGY_SURPLUS")
    hit = (df["predicted_direction"] == actual).astype(float)
    error = (df["predicted_smf"] - df["smf_try"]).abs()

    def line(name, model, rule=None):
        if rule is None:
            print(f"{name}: {model.mean():.3f}")
            return
        by_day = (model - rule).groupby(df["predicted_date"]).mean()
        span = "too few days" if len(by_day) < 6 else "95% {:+.3f} .. {:+.3f}".format(*month_range(by_day))
        print(f"{name}: {rule.mean():.3f} | model minus rule {(model - rule).mean():+.3f} ({span})")

    line("Direction, model", hit)
    line("  MAIN last GIP trade above PTF = deficit", hit, (gip_direction == actual).astype(float))
    line("  same hour yesterday", hit, (df["yesterday"] == actual).astype(float))
    line("Price error TL, model", error)
    line("  MAIN last GIP trade", error, (df["last_trade_smf"] - df["smf_try"]).abs())
    line("  average GIP price", error, (df["gip_rule_smf"] - df["smf_try"]).abs())
    line("  PTF", error, (df["ptf_try"] - df["smf_try"]).abs())
    line("Bias TL (forecast minus actual)", df["predicted_smf"] - df["smf_try"])
    line("80% range holds", df["smf_try"].between(df["smf_low"], df["smf_high"]).astype(float))
    high = df["ptf_try"] > 4500
    print(f"Hours with PTF above 4500: {high.sum()}" + (f", error {error[high].mean():.0f} TL" if high.any() else ""))


if __name__ == "__main__":
    main()
