"""How many alerts do we get if windows are grouped per host and hour, and how many attacks do they catch?

Autoencoder on the 14 per-host features (see features_experiment.py), trained on days 6-8, scored on ALL
windows of the test period. One alert candidate = one (host, hour) with the largest window error in that hour.
For several alert budgets (the K most unusual host-hours of the whole test period) it prints how many
red-team host-hours and red-team windows are inside, and how many hosts that touches. The last table is the
average of the 3 seeds (mean of log error), which removes most of the seed-to-seed variation.

  python m3_anomaly_a/batch/grouping_experiment.py [series file] [test start] [test end]
  default: series_big.pkl.gz, 691200 (day 8) .. 950400 (day 11)
  validation on another period: series_ext.pkl.gz 1036800 1296000   (days 12-15)
"""
import os
import sys
import warnings

import numpy as np
import pandas as pd
from sklearn.neural_network import MLPRegressor
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import features_experiment as fe  # noqa: E402

warnings.filterwarnings("ignore")
BUDGETS = (50, 200, 1000, 5000, 20000, 100000)


def matrix(frame, cols):
    x = frame[cols].to_numpy(dtype=float)
    keep = [i for i, c in enumerate(cols) if not c.startswith("d_")]
    x[:, keep] = np.log1p(x[:, keep])
    return x


def table(label, test, hour, err, days):
    hh = pd.DataFrame({"host": test["host"].to_numpy(), "hour": hour, "err": err, "red": test["redteam"].to_numpy()})
    g = hh.groupby(["host", "hour"]).agg(err=("err", "max"), red=("red", "sum")).reset_index()
    g = g.sort_values("err", ascending=False).reset_index(drop=True)
    n_red_hh, n_red_w = int((g["red"] > 0).sum()), int(g["red"].sum())
    print(f"\n{label}: {len(g)} host-hours (vs {len(test)} windows); "
          f"{n_red_hh} contain red-team activity ({n_red_w} red windows, {test.loc[test['redteam'] == 1, 'host'].nunique()} hosts)")
    print(f"{'budget (host-hours)':>20} {'per day':>9} {'hosts':>7} {'red host-hours':>15} {'red windows':>12}")
    for k in BUDGETS:
        top = g.iloc[:k]
        print(f"{k:>20} {k / days:>9.0f} {top['host'].nunique():>7} "
              f"{int((top['red'] > 0).sum()):>9}/{n_red_hh:<5} {int(top['red'].sum()):>7}/{n_red_w}", flush=True)


def main():
    name = sys.argv[1] if len(sys.argv) > 1 else "series_big.pkl.gz"
    t0 = int(sys.argv[2]) if len(sys.argv) > 2 else fe.SPLIT
    t1 = int(sys.argv[3]) if len(sys.argv) > 3 else 950400
    s = fe.load(name)
    cols = fe.SETS["host"]
    train = s[(s["window_start"] >= fe.WARMUP_END) & (s["window_start"] < fe.SPLIT)]
    test = s[(s["window_start"] >= t0) & (s["window_start"] < t1)].reset_index(drop=True)
    days = (t1 - t0) / 86400
    xt = matrix(train, cols)
    print(f"series {name}: train {len(train)} windows (red {int(train['redteam'].sum())}), "
          f"test {len(test)} windows over {days:.1f} days, red windows {int(test['redteam'].sum())}", flush=True)
    del s
    hour = (test["window_start"] // 3600).to_numpy()
    errs = []
    for seed in (0, 1, 2):
        sub = xt[np.random.RandomState(seed).choice(len(xt), size=300_000, replace=False)]
        sc = StandardScaler().fit(sub)
        a = sc.transform(sub)
        ae = MLPRegressor(hidden_layer_sizes=(8, 3, 8), max_iter=60, early_stopping=True, random_state=seed).fit(a, a)
        err = np.empty(len(test), dtype=np.float32)
        for i in range(0, len(test), 2_000_000):
            b = sc.transform(matrix(test.iloc[i:i + 2_000_000], cols))
            err[i:i + 2_000_000] = ((ae.predict(b) - b) ** 2).sum(axis=1)
        errs.append(err)
        table(f"seed {seed}", test, hour, err, days)
    table("average of 3 seeds", test, hour, np.mean([np.log1p(e) for e in errs], axis=0), days)


if __name__ == "__main__":
    main()
