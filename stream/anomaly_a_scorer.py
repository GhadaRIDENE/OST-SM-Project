"""Stage 2 scorers, with no Kafka in them. Each has score_many(records) -> list of result dicts or None.

AutoencoderScorer: the autoencoder ensemble trained in batch/anomaly_a_train.py (data/model_a_final.joblib).
  It scores the "src" records of host.rates that have a count and the model features (see host_windows.py).
  Inputs, in this order (FEATURES): log1p of count, distinct_dst, new_dst, windows_since_last, windows_seen,
  distinct_user, new_user_dst, failures, then the six d_* values (already logs), standardized by each
  member's saved scaler.
  error  = mean over the members of log(1 + squared rebuild error)
  score  = share of training windows with a smaller error (0..1), read from a saved grid that is fine in
           the tail: 0.999 = among the most unusual 0.1% of training windows, 0.9999 = 0.01%.
  The bundle also holds alert_score, the threshold chosen on a validation period, and warmup_s: while a stream
  is younger than that (dataset time since its first window) every host looks new, so stage 2 sends no alerts.

EwmaScorer: the simple running-average baseline (anomaly_a_ewma.py), needs no trained model.
"""
import math

import numpy as np

from stream.anomaly_a_ewma import RateDetector
from stream.host_windows import COUNTS

LOG_FEATURES = ["count", "distinct_dst", "new_dst", "windows_since_last", "windows_seen",
                "distinct_user", "new_user_dst", "failures"]
FEATURES = LOG_FEATURES + ["d_" + c for c in COUNTS]


def feature_row(r):
    return [math.log1p(r[f]) for f in LOG_FEATURES] + [r["d_" + c] for c in COUNTS]


class AutoencoderScorer:
    name = "autoencoder"

    def __init__(self, bundle):
        ae = bundle["autoencoder"]
        if ae["features"] != FEATURES:
            raise ValueError("model was trained on different features: " + str(ae["features"]))
        self.members = ae["members"]                    # [{"model", "scaler"}, ...]
        self.q_err = np.asarray(ae["quantile_errors"])  # error values ...
        self.q_prob = np.asarray(ae["quantile_probs"])  # ... and the share of training windows below each
        self.default_alert_score = float(ae["alert_score"])
        self.warmup_s = float(bundle.get("info", {}).get("warmup_s", 0))   # no alerts in a stream's first seconds

    def errors(self, x):
        """Ensemble error of a matrix of feature rows (already log-transformed as in feature_row)."""
        out = np.zeros(len(x))
        for m in self.members:
            z = m["scaler"].transform(x)
            out += np.log1p(((m["model"].predict(z) - z) ** 2).sum(axis=1))
        return out / len(self.members)

    def to_score(self, err):
        return np.interp(err, self.q_err, self.q_prob)

    def score_many(self, records):
        out = [None] * len(records)
        idx = [i for i, r in enumerate(records)
               if r["role"] == "src" and r["count"] > 0 and "d_count" in r]
        if not idx:
            return out
        err = self.errors(np.array([feature_row(records[i]) for i in idx]))
        for i, e, p in zip(idx, err, self.to_score(err)):
            out[i] = {"error": round(float(e), 4), "score": round(float(p), 6)}
        return out


class EwmaScorer:
    name = "ewma"
    default_alert_score = 0.5
    warmup_s = 0

    def __init__(self, warmup=30):
        self.det = RateDetector(warmup=warmup)

    def score_many(self, records):
        return [self.det.score(r["host"], r["role"], r["count"]) for r in records]
