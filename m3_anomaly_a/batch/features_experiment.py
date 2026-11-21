"""Do the user features help? Autoencoder and Isolation Forest on data/series_big.pkl.gz, 5 seeds each.

Feature sets
  base   log1p of events_src, distinct_dst, new_dst, windows_since_last, windows_seen   (as in model_a.py)
  user   base + distinct_user, new_user_dst, failures (all log1p)
  host   user + for each count its difference from the host's own average over its earlier windows
         (so "unusual for THIS host", not only "unusual among all hosts")

Time split: windows before WARMUP_END are dropped (everything looks "new" at the start of the slice),
train = WARMUP_END .. SPLIT, test = SPLIT .. end. Red-team labels are used only to evaluate.
Test negatives are sampled (all red windows are kept), which leaves AUC and recall unchanged in expectation.
Alert-rate columns: share of red-team test windows ranked in the top x% of test windows.

  python m3_anomaly_a/batch/features_experiment.py [base] [user] [host]   (default: all three)
"""
import os
import sys
import warnings

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.neural_network import MLPRegressor
from sklearn.preprocessing import StandardScaler

warnings.filterwarnings("ignore")
DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data")
START, WARMUP_END, SPLIT, W = 432000, 432000 + 86400, 691200, 10   # day 5, day 6, day 8
SEEDS = [0, 1, 2, 3, 4]
SETS = {
    "base": ["events_src", "distinct_dst", "new_dst", "windows_since_last", "windows_seen"],
    "user": ["events_src", "distinct_dst", "new_dst", "windows_since_last", "windows_seen",
             "distinct_user", "new_user_dst", "failures"],
}
COUNTS = ["events_src", "distinct_dst", "new_dst", "distinct_user", "new_user_dst", "failures"]
SETS["host"] = SETS["user"] + ["d_" + c for c in COUNTS]


def load(name="series_big.pkl.gz", drop_warmup=True, start=None):
    s = pd.read_pickle(os.path.join(DATA, name)).sort_values(["host", "window_start"])
    prev = s.groupby("host")["window_start"].shift(1)
    s["windows_since_last"] = ((s["window_start"] - prev.fillna((START if start is None else start) - W)) // W).astype(np.int32)
    s["windows_seen"] = s.groupby("host").cumcount().astype(np.int32)
    g = s.groupby("host")
    for c in COUNTS:   # difference from the host's own mean of log1p(c) over its EARLIER windows (0 for the first)
        v = np.log1p(s[c].to_numpy(dtype=np.float64))
        cs = pd.Series(v, index=s.index).groupby(s["host"]).cumsum().to_numpy()
        n = s["windows_seen"].to_numpy()
        past = np.where(n > 0, (cs - v) / np.maximum(n, 1), v)
        s["d_" + c] = (v - past).astype(np.float32)
    return (s[s["window_start"] >= WARMUP_END] if drop_warmup else s).reset_index(drop=True)


def rank_metrics(score, red):
    order = np.argsort(-score, kind="stable")
    rank = np.empty(len(score), dtype=np.int64)
    rank[order] = np.arange(len(score))
    pct = rank[red] / len(score) * 100
    out = {"auc": roc_auc_score(red, score), "ap": average_precision_score(red, score)}
    for x in (0.1, 1, 3, 10):
        out[f"top{x}%"] = (pct <= x).mean()
    return out


def main():
    s = load()
    train = s[s["window_start"] < SPLIT]
    test = s[s["window_start"] >= SPLIT]
    neg = test[test["redteam"] == 0].sample(n=min(1_500_000, (test["redteam"] == 0).sum()), random_state=0)
    test = pd.concat([neg, test[test["redteam"] == 1]]).reset_index(drop=True)
    red = test["redteam"].to_numpy() == 1
    print(f"rows {len(s)}, train {len(train)} (red {int(train['redteam'].sum())}), "
          f"test sample {len(test)} (red windows {red.sum()}, hosts {test.loc[red, 'host'].nunique()})", flush=True)

    rows = []
    for name, cols in {k: v for k, v in SETS.items() if k in (sys.argv[1:] or SETS)}.items():
        xt = train[cols].to_numpy(dtype=float)
        xs = test[cols].to_numpy(dtype=float)
        keep = [i for i, c in enumerate(cols) if not c.startswith("d_")]   # differences are already logs
        xt[:, keep], xs[:, keep] = np.log1p(xt[:, keep]), np.log1p(xs[:, keep])
        for seed in SEEDS:
            sub = xt[np.random.RandomState(seed).choice(len(xt), size=min(300_000, len(xt)), replace=False)]
            sc = StandardScaler().fit(sub)
            a, b = sc.transform(sub), sc.transform(xs)
            ae = MLPRegressor(hidden_layer_sizes=(8, 3, 8), max_iter=60, early_stopping=True, random_state=seed)
            ae.fit(a, a)
            rows.append({"features": name, "model": "autoencoder", "seed": seed,
                         **rank_metrics(((ae.predict(b) - b) ** 2).sum(axis=1), red)})
            iso = IsolationForest(n_estimators=200, max_samples=65536, random_state=seed, n_jobs=-1).fit(a)
            rows.append({"features": name, "model": "iforest", "seed": seed,
                         **rank_metrics(-iso.score_samples(b), red)})
            print(f"{name} seed {seed} done", flush=True)
    r = pd.DataFrame(rows)
    pd.set_option("display.width", 200)
    print(r.groupby(["features", "model"]).agg(["mean", "std"]).drop(columns="seed").round(3).to_string())


if __name__ == "__main__":
    main()
