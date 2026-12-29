"""Early-failure detector applied to each window (bonus: ML model on the stream).

A random forest trained offline (ml/train_anomaly.py) on simulated windows,
labelled "compressor failing" or "normal" (door openings included). It looks
at the shape of the window rather than its level: a steady climb with flat
humidity is a failing compressor, a short spike with a humidity bump is a
door. It raises a FAILURE_RISK warning, usually several minutes before the
5-minute average crosses 8 °C. The critical alerts stay the simple,
explainable threshold rules.
"""
import os

import joblib
import numpy as np

THRESHOLD = 0.8  # probability above which a window is flagged (fewer false alarms than 0.5)
FEATURES = ["slope_per_min", "trend_corr", "range", "std_temp", "avg_humidity"]


def features(row):
    return [row["slope_per_min"] or 0.0,
            row["trend_corr"] or 0.0,
            (row["max_obs"] or 0.0) - (row["min_obs"] or 0.0),
            row["std_temp"] or 0.0,
            row["avg_humidity"] or 0.0]


def load_model(path):
    if path and os.path.exists(path):
        return joblib.load(path)
    return None


def is_anomaly(model, X):
    return model.predict_proba(np.asarray(X, dtype=float))[:, 1] >= THRESHOLD
