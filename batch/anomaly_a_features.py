"""Loads the host series (data/series_*.pkl.gz) and adds the features of the autoencoder (anomaly A).

Features per (host, 10 s window), all log1p in anomaly_a_train.py:
  events_src, distinct_dst, new_dst, windows_since_last, windows_seen, distinct_user, new_user_dst, failures
  + for each count its difference from the host's own average over its earlier windows
    (d_*, so "unusual for THIS host", not only "unusual among all hosts").

Windows before WARMUP_END (day 6) are dropped: at the start of the slice everything looks "new".
Used by batch/anomaly_a_train.py.
"""
import os

import numpy as np
import pandas as pd

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
START, WARMUP_END, W = 432000, 432000 + 86400, 10   # day 5, day 6, window length in seconds
COUNTS = ["events_src", "distinct_dst", "new_dst", "distinct_user", "new_user_dst", "failures"]


def load(name="series_big.pkl.gz", drop_warmup=True, start=None):
    s = pd.read_pickle(os.path.join(DATA, name)).sort_values(["host", "window_start"])
    prev = s.groupby("host")["window_start"].shift(1)
    s["windows_since_last"] = ((s["window_start"] - prev.fillna((START if start is None else start) - W)) // W).astype(np.int32)
    s["windows_seen"] = s.groupby("host").cumcount().astype(np.int32)
    for c in COUNTS:   # difference from the host's own mean of log1p(c) over its EARLIER windows (0 for the first)
        v = np.log1p(s[c].to_numpy(dtype=np.float64))
        cs = pd.Series(v, index=s.index).groupby(s["host"]).cumsum().to_numpy()
        n = s["windows_seen"].to_numpy()
        past = np.where(n > 0, (cs - v) / np.maximum(n, 1), v)
        s["d_" + c] = (v - past).astype(np.float32)
    return (s[s["window_start"] >= WARMUP_END] if drop_warmup else s).reset_index(drop=True)
