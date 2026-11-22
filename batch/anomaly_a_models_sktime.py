"""Batch 1: train and compare anomaly models on the per-host series (data/series.csv.gz).

Time split (LANL seconds): train = windows before SPLIT, test = windows from SPLIT on.
Labels (`redteam`) are used only to evaluate, never as a model input.

Models, each giving every (host, window) of the test period a score (higher = more anomalous):
  ewma      the stage 2 baseline (stream/anomaly_a_ewma.py) run over the series
  hampel    sktime HampelDetector (rolling median / MAD) on each busy host's dense event-count series
  forecast  sktime ExponentialSmoothing per busy host, trained on the train period; score = one-step-ahead error
  autoenc   autoencoder (scikit-learn MLPRegressor, 5-8-3-8-5) on the same features; score = rebuild error
  hybrid    larger of the forecast and Isolation Forest scores (each as its share of test windows below it)
  sublof    sktime SubLOF (Local Outlier Factor per block of the series) on the same series; flags only
  iforest   Isolation Forest on window features including novelty (new destinations, time since
            the host was last active, how often it was seen before)

Evaluation: for the red-team windows in the test period, where do they rank among all test windows?
(0% = most anomalous window of all.) Also written: data/scores_batch.csv.gz and data/model_a.joblib.

Run:  python -m batch.anomaly_a_models_sktime
Extra packages, not in requirements.txt (this is the first comparison, kept as a record):  pip install sktime statsmodels pyod hmmlearn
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
from stream.anomaly_a_ewma import RateDetector  # noqa: E402

DATA = os.path.join(HERE, "..", "data")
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


def fit_forecasters(s):
    """sktime ExponentialSmoothing per busy host, trained on the train period only.

    sktime learns each host's smoothing level and starting level. The one-step-ahead forecast is then the
    usual exponential-smoothing update (level += alpha * error), run over the whole dense series.
    Score of a window = |actual - forecast| / sigma, sigma = std of the host's train errors (at least 1).
    Returns the score per row of `s` (0 for hosts without a forecaster and for train rows), and the state
    each host needs to continue live (level at the split, alpha, sigma).
    """
    from sktime.forecasting.exp_smoothing import ExponentialSmoothing

    n = (END - START) // WINDOW_S + 1
    n_train = (SPLIT - START) // WINDOW_S
    busy = s[s["window_start"] < SPLIT].groupby("host").size()
    busy = busy[busy >= MIN_TRAIN_WINDOWS].index
    out = np.zeros(len(s))
    state, failed = {}, 0
    pos = s.groupby("host").indices
    for h in busy:
        idx = pos[h]
        slot = ((s["window_start"].values[idx] - START) // WINDOW_S).astype(int)
        dense = np.zeros(n)
        dense[slot] = s["events_src"].values[idx]
        try:
            f = ExponentialSmoothing().fit(pd.Series(dense[:n_train]))
            p = f._fitted_forecaster.params
            alpha, level = float(p["smoothing_level"]), float(p["initial_level"])
        except Exception:
            failed += 1
            continue
        err = np.empty(n)
        for t in range(n):
            err[t] = dense[t] - level            # error of the one-step-ahead forecast
            level += alpha * err[t]
            if t == n_train - 1:
                level_at_split = level
        sigma = max(float(np.std(err[:n_train])), 1.0)
        z = np.abs(err) / sigma
        out[idx] = z[slot]
        state[h] = {"alpha": alpha, "level": level_at_split, "sigma": sigma}
    out[s["window_start"].values < SPLIT] = 0
    print(f"forecast: sktime ExponentialSmoothing trained for {len(state)} busy hosts ({failed} failed)")
    return out, state


def fit_pyod_iforest(s, test):
    """The Isolation Forest as an sktime detector (PyODDetector wrapping pyod's IForest).

    sktime's wrapper only returns the flagged windows (contamination = share flagged), so the graded
    score is read from the fitted estimator underneath (decision_function).
    """
    from pyod.models.iforest import IForest
    from sktime.detection.adapters._pyod import PyODDetector

    train = s.loc[s["window_start"] < SPLIT, FEATURES].reset_index(drop=True)
    det = PyODDetector(IForest(n_estimators=200, max_samples=65536, contamination=0.01,
                               random_state=0, n_jobs=-1)).fit(train)
    flagged = det.predict(s.loc[test, FEATURES].reset_index(drop=True))
    score = np.zeros(len(s))
    score[test] = det.estimator_.decision_function(s.loc[test, FEATURES].values)
    print(f"pyod-iforest: sktime PyODDetector flags {len(flagged)} test windows "
          f"({len(flagged) / test.sum() * 100:.2f}% of all test windows)")
    return score


def fit_poisson_hmm(s):
    """sktime PoissonHMM per busy host: counts are generated by hidden states with their own average rate.

    Fitted on the train period, then each window of the whole series is assigned its most likely state.
    Score = -log P(count | rate of that state): a count that is unlikely even in its best state is odd.
    """
    from scipy.stats import poisson
    from sktime.detection.hmm_learn.poisson import PoissonHMM

    n = (END - START) // WINDOW_S + 1
    n_train = (SPLIT - START) // WINDOW_S
    busy = s[s["window_start"] < SPLIT].groupby("host").size()
    busy = busy[busy >= MIN_TRAIN_WINDOWS].index
    out = np.zeros(len(s))
    pos = s.groupby("host").indices
    failed = 0
    for h in busy:
        idx = pos[h]
        slot = ((s["window_start"].values[idx] - START) // WINDOW_S).astype(int)
        dense = np.zeros(n)
        dense[slot] = s["events_src"].values[idx]
        x = pd.DataFrame({"events": dense.astype(int)})
        try:
            det = PoissonHMM(n_components=2, random_state=0, n_iter=50).fit(x.iloc[:n_train])
            hmm = det._hmm_estimator
            states = hmm.predict(x.values)
            lam = np.maximum(hmm.lambdas_.ravel(), 1e-3)[states]
        except Exception:
            failed += 1
            continue
        out[idx] = -poisson.logpmf(dense, lam)[slot]
    out[s["window_start"].values < SPLIT] = 0
    print(f"poisson-hmm: sktime PoissonHMM (2 states) trained for {len(busy) - failed} busy hosts ({failed} failed)")
    return out


def fit_autoencoder(s, test):
    """Autoencoder on the window features: a small neural network trained to rebuild its own input.

    5 features -> 8 -> 3 -> 8 -> 5. The narrow middle layer (3 numbers) forces it to learn what normal
    windows look like; a window it rebuilds badly is unusual. Score = squared rebuild error.
    Counts are log-transformed and every feature standardized (fitted on train rows only).
    Trained on a random 300,000 of the train rows (fixed seed) to keep it fast.
    """
    from sklearn.neural_network import MLPRegressor
    from sklearn.preprocessing import StandardScaler

    def prep(frame, scaler=None):
        x = frame[FEATURES].copy()
        for c in ("events_src", "distinct_dst", "new_dst"):
            x[c] = np.log1p(x[c])
        return x.values if scaler is None else scaler.transform(x.values)

    train = s[s["window_start"] < SPLIT]
    train = train.sample(n=min(300_000, len(train)), random_state=0)
    raw = prep(train)
    scaler = StandardScaler().fit(raw)
    x_train = scaler.transform(raw)
    ae = MLPRegressor(hidden_layer_sizes=(8, 3, 8), activation="relu", max_iter=60,
                      early_stopping=True, random_state=0)
    ae.fit(x_train, x_train)
    x_test = prep(s[test], scaler)
    err = ((ae.predict(x_test) - x_test) ** 2).sum(axis=1)
    out = np.zeros(len(s))
    out[test] = err
    train_err = ((ae.predict(x_train) - x_train) ** 2).sum(axis=1)
    print(f"autoencoder: trained {ae.n_iter_} epochs on {len(x_train)} windows, "
          f"mean rebuild error train {train_err.mean():.3f}")
    # stage 2 turns a rebuild error into 0..1 as "share of training windows with a smaller error"
    quantiles = np.quantile(train_err, np.linspace(0, 1, 1001))
    return out, {"model": ae, "scaler": scaler, "error_quantiles": quantiles}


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
    forecast, fstate = fit_forecasters(s)
    autoenc, ae_model = fit_autoencoder(s, test)
    iforest = np.where(test, -model.score_samples(s[FEATURES]), 0.0)
    # hybrid: each model's score becomes its share of test windows scored lower, then the larger one wins
    pct = lambda x: np.where(test, pd.Series(np.where(test, x, np.nan)).rank(pct=True).fillna(0).values, 0.0)
    hybrid = np.maximum(pct(iforest), np.where(forecast > 0, pct(forecast), 0.0))
    scores = {
        "ewma": score_ewma(s),
        "hampel": score_hampel(s),
        "sublof": score_sublof(s),
        "forecast": forecast,
        "poishmm": fit_poisson_hmm(s),
        "pyodif": fit_pyod_iforest(s, test),
        "autoenc": autoenc,
        "iforest": iforest,
        "hybrid": hybrid,
    }
    print()
    for name, sc in scores.items():
        evaluate(name, sc, s, test)

    out = s.loc[test, ["window_start", "host", "events_src", "distinct_dst", "new_dst", "redteam"]].copy()
    for name, sc in scores.items():
        out[name] = sc[test]
    out.to_csv(os.path.join(DATA, "scores_batch.csv.gz"), index=False)
    joblib.dump({"model": model, "features": FEATURES, "forecasters": fstate,
                 "autoencoder": ae_model},
                os.path.join(DATA, "model_a.joblib"))
    print("\nwrote data/scores_batch.csv.gz and data/model_a.joblib")


if __name__ == "__main__":
    main()
