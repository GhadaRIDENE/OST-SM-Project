"""Batch 1: train and compare anomaly models on the per-host series (data/series.csv.gz).

Time split (LANL seconds): train = windows before SPLIT, test = windows from SPLIT on.
Labels (`redteam`) are used only to evaluate, never as a model input.

Models, each giving every (host, window) of the test period a score (higher = more anomalous):
  ewma      the stage 2 baseline (stream/detector.py) run over the series
  hampel    sktime HampelDetector (rolling median / MAD) on each busy host's dense event-count series
  sublof    sktime SubLOF (Local Outlier Factor per block of the series) on the same series; flags only
  iforest   Isolation Forest on window features including novelty (new destinations, time since
            the host was last active, how often it was seen before)

Evaluation: for the red-team windows in the test period, where do they rank among all test windows?
(0% = most anomalous window of all.) Also written: data/scores_batch.csv.gz and data/model_a.joblib.

Run:  python m3_anomaly_a/batch/model_a.py
"""
import os
import sys
import warnings

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, roc_auc_score
from sktime.detection.hampel import HampelDetector

warnings.filterwarnings("ignore")
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "stream"))
from detector import RateDetector  # noqa: E402

DATA = os.path.join(HERE, "..", "..", "data")
START, END, WINDOW_S = 140000, 165000, 10
SPLIT = 152500            # half of the sample
SUBLOF_BLOCK = 251        # SubLOF fits one LOF per block of this many 10 s windows (251 so no block is left with 1 point)
MIN_TRAIN_WINDOWS = 300  # a host needs this many active train windows to get a Hampel series (of 1250)
FEATURES = ["events_src", "distinct_dst", "new_dst", "log_gap", "log_seen"]


def load():
    s = pd.read_csv(os.path.join(DATA, "series.csv.gz")).sort_values(["host", "window_start"])
    prev = s.groupby("host")["window_start"].shift(1)
    s["log_gap"] = np.log1p((s["window_start"] - prev.fillna(START - WINDOW_S)) / WINDOW_S)
    s["log_seen"] = np.log1p(s.groupby("host").cumcount())  # active windows of the host before this one
    return s.reset_index(drop=True)


def score_ewma(s):
    det, out = RateDetector(), np.zeros(len(s))
    for i, (h, w, c) in enumerate(zip(s["host"], s["window_start"], s["events_src"])):
        res = det.score(h, "src", c)
        if res is not None and w >= SPLIT:
            out[i] = res["score"]
    return out


def score_hampel(s):
    """sktime HampelDetector per busy host on the dense series (quiet windows = 0 events)."""
    n = (END - START) // WINDOW_S + 1
    train = s[s["window_start"] < SPLIT]
    busy = train.groupby("host").size()
    busy = busy[busy >= MIN_TRAIN_WINDOWS].index
    out = np.zeros(len(s))
    pos = s.groupby("host").indices
    for h in busy:
        idx = pos[h]
        dense = np.zeros(n)
        dense[((s["window_start"].values[idx] - START) // WINDOW_S).astype(int)] = s["events_src"].values[idx]
        sc = HampelDetector(window_length=61, n_sigma=3).fit(pd.Series(dense)).transform_scores(pd.Series(dense))
        sc = np.asarray(sc).ravel()
        out[idx] = sc[((s["window_start"].values[idx] - START) // WINDOW_S).astype(int)]
    out[s["window_start"].values < SPLIT] = 0
    print(f"hampel: {len(busy)} busy hosts get a series; all other hosts score 0")
    return out


def score_sublof(s):
    """sktime SubLOF per busy host on the dense series. It only flags (1) or not (0); no graded score.

    SubLOF cuts the series into blocks of SUBLOF_BLOCK windows and fits one Local Outlier Factor per
    block, so it is fitted and applied on the host's whole series (no labels used).
    """
    from sktime.detection.lof import SubLOF

    n = (END - START) // WINDOW_S + 1
    train = s[s["window_start"] < SPLIT]
    busy = train.groupby("host").size()
    busy = busy[busy >= MIN_TRAIN_WINDOWS].index
    out = np.zeros(len(s))
    pos = s.groupby("host").indices
    for h in busy:
        idx = pos[h]
        slot = ((s["window_start"].values[idx] - START) // WINDOW_S).astype(int)
        dense = np.zeros(n)
        dense[slot] = s["events_src"].values[idx]
        x = pd.Series(dense)
        flagged = SubLOF(n_neighbors=20, window_size=SUBLOF_BLOCK, novelty=True).fit(x).predict(x)
        flag = np.zeros(n)
        flag[np.asarray(flagged).ravel().astype(int)] = 1
        out[idx] = flag[slot]
    out[s["window_start"].values < SPLIT] = 0
    print(f"sublof: {len(busy)} busy hosts; flagged {int(out.sum())} test windows "
          f"({out.sum() / (s['window_start'] >= SPLIT).sum() * 100:.2f}% of all test windows)")
    return out


def fit_iforest(s):
    train = s[s["window_start"] < SPLIT]
    model = IsolationForest(n_estimators=200, max_samples=65536, random_state=0, n_jobs=-1)
    model.fit(train[FEATURES])
    return model


def evaluate(name, score, s, test):
    sc = pd.Series(score[test])
    red = s.loc[test, "redteam"].values == 1
    # rank of each red window: share of test windows scoring higher (ties count half)
    srt = np.sort(sc.values)
    higher = len(srt) - np.searchsorted(srt, sc.values[red], side="right")
    equal = np.searchsorted(srt, sc.values[red], side="right") - np.searchsorted(srt, sc.values[red], side="left")
    pct = (higher + equal / 2) / len(srt) * 100
    auc = roc_auc_score(red, sc.values)
    ap = average_precision_score(red, sc.values)
    print(f"{name:8s} ROC-AUC {auc:.3f}  avg-precision {ap:.5f}  "
          f"recall in top 1%: {(pct <= 1).sum()}/{red.sum()}  top 5%: {(pct <= 5).sum()}/{red.sum()}  "
          f"| red-window ranks (% scoring higher): " + ", ".join(f"{p:.1f}" for p in sorted(pct)))


def main():
    s = load()
    test = (s["window_start"] >= SPLIT).values
    print(f"{len(s)} rows, test rows {test.sum()}, red-team windows total {s['redteam'].sum()}, "
          f"in test {s.loc[test, 'redteam'].sum()}")

    model = fit_iforest(s)
    scores = {
        "ewma": score_ewma(s),
        "hampel": score_hampel(s),
        "sublof": score_sublof(s),
        "iforest": np.where(test, -model.score_samples(s[FEATURES]), 0.0),
    }
    print()
    for name, sc in scores.items():
        evaluate(name, sc, s, test)

    out = s.loc[test, ["window_start", "host", "events_src", "distinct_dst", "new_dst", "redteam"]].copy()
    for name, sc in scores.items():
        out[name] = sc[test]
    out.to_csv(os.path.join(DATA, "scores_batch.csv.gz"), index=False)
    joblib.dump({"model": model, "features": FEATURES}, os.path.join(DATA, "model_a.joblib"))
    print("\nwrote data/scores_batch.csv.gz and data/model_a.joblib")


if __name__ == "__main__":
    main()
