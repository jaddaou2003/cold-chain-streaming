"""Train the early-failure classifier used by the Spark job.

Output: spark/model/failure_model.joblib

Training data comes from the same fridge model as the simulator: 12 hours
per fridge, with random door openings and a compressor breakdown every two
hours or so. The data is cut into the same 5-minute windows sliding every
minute as in the streaming job. A window is labelled 1 when a breakdown has
been going on for at least one minute inside it.

The point is to warn earlier than the threshold rule: when the compressor
fails, the 5-minute average needs several minutes to pass 8 °C, but the
shape of the window (a steady climb, humidity flat, unlike an open door)
is visible much sooner.

    python ml/train_anomaly.py
"""
import os
import random
import sys

import joblib
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import precision_score, recall_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "simulator"))
sys.path.insert(0, os.path.join(HERE, "..", "spark"))
from anomaly import FEATURES, THRESHOLD, features  # noqa: E402
from model import Fridge  # noqa: E402

INTERVAL = 2.0
WINDOW_S, SLIDE_S = 300, 60
BREAKDOWN_S = 1200
OUT = os.path.join(HERE, "..", "spark", "model", "failure_model.joblib")


def simulate(fridge, rng, hours, breakdown_every=7200):
    """Return rows (t, temperature, humidity, broken_since) every INTERVAL seconds."""
    t, out = 0.0, []
    next_breakdown = rng.uniform(1800, breakdown_every)
    broken_since = None
    while t < hours * 3600:
        if rng.random() < 0.004:
            fridge.open_door(t, rng.uniform(20, 60))
        if t >= next_breakdown:
            fridge.break_down(t, BREAKDOWN_S)
            broken_since = t
            next_breakdown = t + BREAKDOWN_S + rng.uniform(2400, breakdown_every)
        if broken_since is not None and t > broken_since + BREAKDOWN_S:
            broken_since = None
        temp, hum = fridge.step(t, INTERVAL)
        out.append((t, temp, hum, -1.0 if broken_since is None else broken_since))
        t += INTERVAL
    return np.array(out)


def windows(series):
    """Same statistics as processing.windowed_stats, plus the label."""
    rows, labels = [], []
    start = 0.0
    while start + WINDOW_S <= series[-1, 0]:
        w = series[(series[:, 0] >= start) & (series[:, 0] < start + WINDOW_S)]
        t, temp, hum, since = w[:, 0], w[:, 1], w[:, 2], w[:, 3]
        rows.append({
            "avg_temp": temp.mean(), "min_obs": temp.min(), "max_obs": temp.max(),
            "std_temp": temp.std(ddof=1), "avg_humidity": hum.mean(),
            "slope_per_min": np.polyfit(t / 60.0, temp, 1)[0],
            "trend_corr": np.corrcoef(t, temp)[0, 1],
        })
        last = since[-1]
        labels.append(int(last >= 0 and (start + WINDOW_S) - last >= 60))
        start += SLIDE_S
    return rows, labels


def dataset(seeds, hours):
    X, y, avg = [], [], []
    for seed in seeds:
        rng = random.Random(seed)
        rows, labels = windows(simulate(Fridge(f"F{seed}", rng=random.Random(seed * 7)), rng, hours))
        X += [features(r) for r in rows]
        y += labels
        avg += [r["avg_temp"] for r in rows]
    return np.array(X), np.array(y), np.array(avg)


def main():
    X, y, _ = dataset(range(1, 9), 12)
    model = RandomForestClassifier(n_estimators=100, max_depth=8, min_samples_leaf=5,
                                   class_weight="balanced", random_state=42).fit(X, y)

    # evaluation on fridges that were not used for training
    Xt, yt, avg = dataset(range(101, 105), 12)
    pred = model.predict_proba(Xt)[:, 1] >= THRESHOLD
    early = (yt == 1) & (avg <= 8.0)  # failing, but the threshold rule has not fired yet
    print(f"trained on {len(X)} windows ({y.mean():.1%} failing), features: {FEATURES}")
    print(f"test (threshold {THRESHOLD}): precision {precision_score(yt, pred):.2f}, recall {recall_score(yt, pred):.2f}, "
          f"false alarms on normal windows {pred[yt == 0].mean():.2%}, "
          f"caught before the 8 °C rule: {pred[early].mean():.0%} of {early.sum()} windows")

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    joblib.dump(model, OUT)
    print(f"saved {os.path.normpath(OUT)}")


if __name__ == "__main__":
    main()
