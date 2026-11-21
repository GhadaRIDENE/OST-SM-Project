"""Batch: train the final model A and choose its alert threshold.

Model: ensemble of 3 autoencoders (scikit-learn MLPRegressor 8-3-8 hidden layers, one per seed, each trained on
300,000 random train windows) on the 14 features of stream/windowing.py (the counts and the host's own
running averages). Window error = mean over the members of log(1 + squared rebuild error).
Score = share of training windows with a smaller error (fine grid in the tail).

Periods (LANL seconds, from data/series_ext.pkl.gz):
  train       day 6 .. day 8   (day 5, the first day of the slice, is left out: every host looks new then; training on
                               it cut the red-team hits in half. Stage 2 therefore sends no alerts during
                               the first WARMUP_S seconds of dataset time of a stream)
  validation  day 8 .. day 11  -> chooses the alert threshold: the one that flags BUDGET_PER_DAY host-hours a day
  test        day 12 .. day 15 -> never used for any choice; reported only
A host-hour is flagged when any window of that host in that hour reaches the threshold. Alerts: one per host
and day for hosts flagged in at least 2 different hours of that day (stream/alerting.py). Red-team labels are used only to report.

  python m3_anomaly_a/batch/model_a_final.py        (needs data/series_ext.pkl.gz: build_series_big.py)
Writes data/model_a_final.joblib.
"""
import os
import sys
import warnings

import joblib
import numpy as np
import pandas as pd
from sklearn.neural_network import MLPRegressor
from sklearn.preprocessing import StandardScaler

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "stream"))
import features_experiment as fe  # noqa: E402
from ae_scorer import FEATURES, LOG_FEATURES  # noqa: E402

warnings.filterwarnings("ignore")
SERIES = "series_ext.pkl.gz"
TRAIN, VAL, TEST = (518400, 691200), (691200, 950400), (1036800, 1296000)
WARMUP_S = 86400
BUDGET_PER_DAY = 1700
SEEDS = (0, 1, 2)
ROWS_PER_MEMBER = 300_000


def matrix(frame):
    x = frame[FEATURES].to_numpy(dtype=float)
    x[:, :len(LOG_FEATURES)] = np.log1p(x[:, :len(LOG_FEATURES)])
    return x


def errors(members, frame):
    out = np.empty(len(frame))
    for i in range(0, len(frame), 2_000_000):
        x, e = matrix(frame.iloc[i:i + 2_000_000]), 0
        for m in members:
            z = m["scaler"].transform(x)
            e = e + np.log1p(((m["model"].predict(z) - z) ** 2).sum(axis=1))
        out[i:i + 2_000_000] = e / len(members)
    return out


def host_hours(frame, err):
    hh = pd.DataFrame({"host": frame["host"].to_numpy(), "hour": (frame["window_start"] // 3600).to_numpy(),
                       "err": err, "red": frame["redteam"].to_numpy()})
    return hh.groupby(["host", "hour"]).agg(err=("err", "max"), red=("red", "sum")).reset_index()


def report(label, g, threshold, days):
    flagged = g[g["err"] >= threshold]
    n_red = int((g["red"] > 0).sum())
    print(f"{label}: {len(flagged)} host-hours flagged ({len(flagged) / days:.0f}/day, {flagged['host'].nunique()} hosts, "
          f"{len(flagged) / len(g):.2%} of {len(g)}); red-team host-hours found {int((flagged['red'] > 0).sum())}/{n_red}, "
          f"red windows in them {int(flagged['red'].sum())}/{int(g['red'].sum())}", flush=True)


def write_alerts(frame, err, threshold, q_err, probs, min_hours=2):
    """One alert per host and day, for hosts unusual in at least min_hours different hours of that day.

    Same rule as stream/alerting.py (stage 2). Each alert uses the host's most unusual window of the day;
    count = number of unusual hours of that day. Written in the team alert format.
    """
    import json
    import uuid
    df = frame.assign(err=err, hour=frame["window_start"] // 3600)
    top = df.loc[df.groupby(["host", "hour"])["err"].idxmax()]        # one row per host-hour
    top = top[top["err"] >= threshold]
    top = top.assign(day=top["window_start"] // 86400)
    n_hours = top.groupby(["host", "day"]).size().rename("n_hours")
    best = top.loc[top.groupby(["host", "day"])["err"].idxmax()].join(n_hours, on=["host", "day"])
    best = best[best["n_hours"] >= min_hours].sort_values("window_start")
    out = os.path.join(HERE, "..", "..", "data", "anomaly_a_alerts_test.jsonl")
    with open(out, "w", encoding="utf-8") as f:
        for r, sc in zip(best.itertuples(), np.interp(best["err"], q_err, probs)):
            ts = pd.Timestamp(int(r.window_start), unit="s", tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
            f.write(json.dumps({
                "alert_id": uuid.uuid4().hex, "timestamp": ts, "source_stage": "anomaly_a", "dataset": "lanl",
                "host": r.host, "score": round(float(sc), 6), "count": int(r.n_hours),
                "label": f"unusual activity in {int(r.n_hours)} different hours of one day "
                         f"(most unusual window: {r.count} events)",
            }) + "\n")
    print(f"wrote {len(best)} alerts (host-days with >= {min_hours} unusual hours) to {out}")


def main():
    s = fe.load(SERIES)
    s = s.rename(columns={"events_src": "count", "d_events_src": "d_count"})
    part = {name: s[(s["window_start"] >= a) & (s["window_start"] < b)].reset_index(drop=True)
            for name, (a, b) in (("train", TRAIN), ("val", VAL), ("test", TEST))}
    del s
    for name, f in part.items():
        print(f"{name}: {len(f)} windows, red windows {int(f['redteam'].sum())}", flush=True)

    x_train = matrix(part["train"])
    members = []
    for seed in SEEDS:
        sub = x_train[np.random.RandomState(seed).choice(len(x_train), size=ROWS_PER_MEMBER, replace=False)]
        sc = StandardScaler().fit(sub)
        z = sc.transform(sub)
        net = MLPRegressor(hidden_layer_sizes=(8, 3, 8), max_iter=60, early_stopping=True, random_state=seed).fit(z, z)
        members.append({"model": net, "scaler": sc})
        print(f"member {seed} trained ({net.n_iter_} epochs)", flush=True)
    del x_train

    err_train = errors(members, part["train"])
    probs = np.unique(np.concatenate([np.linspace(0, 0.99, 100), 1 - np.logspace(-2, -6, 150), [1.0]]))
    q_err = np.quantile(err_train, probs)
    print(f"train error grid: median {q_err[np.searchsorted(probs, 0.5)]:.3f}, "
          f"99.99th pct {np.quantile(err_train, 0.9999):.3f}, max {q_err[-1]:.3f}", flush=True)
    del err_train

    val_days = (VAL[1] - VAL[0]) / 86400
    g_val = host_hours(part["val"], errors(members, part["val"]))
    k = int(BUDGET_PER_DAY * val_days)
    threshold_err = np.sort(g_val["err"].to_numpy())[::-1][k - 1]
    alert_score = float(np.interp(threshold_err, q_err, probs))
    print(f"\nthreshold from the validation period (top {k} host-hours): error {threshold_err:.3f} = score {alert_score:.6f}")
    report("validation", g_val, threshold_err, val_days)

    test_days = (TEST[1] - TEST[0]) / 86400
    err_test = errors(members, part["test"])
    g_test = host_hours(part["test"], err_test)
    report("test      ", g_test, threshold_err, test_days)
    write_alerts(part["test"], err_test, threshold_err, q_err, probs)

    out = os.path.join(HERE, "..", "..", "data", "model_a_final.joblib")
    joblib.dump({"autoencoder": {"features": FEATURES, "members": members, "quantile_errors": q_err,
                                 "quantile_probs": probs, "alert_score": round(alert_score, 6)},
                 "info": {"train": TRAIN, "validation": VAL, "test": TEST, "budget_per_day": BUDGET_PER_DAY, "warmup_s": WARMUP_S}}, out)
    print(f"saved {out}")


if __name__ == "__main__":
    main()
