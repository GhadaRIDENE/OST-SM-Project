"""Batch step 1 for a bigger slice of LANL, read straight from auth.txt.gz (no JSON sample in between).

One row per (host, 10 s window) with at least one event as source, written to data/series_big.pkl.gz:
  window_start    LANL seconds, multiple of 10
  host
  events_src      events the host started
  distinct_dst    different computers it logged on to in the window
  new_dst         of those, how many the host had never contacted before (since START)
  distinct_user   different user accounts that started events from the host in the window
  new_user_dst    (user, destination) pairs the host used that nobody had used in an earlier window since START
  failures        events in the window whose result is not Success (LANL writes Fail)
  redteam         1 if a red-team event started from this host in this window (label, never a model input)

"Never before" means since START: the first windows of a run look new. The models drop a warm-up period.
The file is time-ordered, so it is read once in chunks; a window that is cut by a chunk edge is carried
over to the next chunk.

  python m3_anomaly_a/batch/build_series_big.py [--start 432000] [--end 950400]
"""
import argparse
import gzip
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "..", "data")
WINDOW_S = 10


class Ids:
    """Strings -> small integers, the same everywhere."""
    def __init__(self):
        self.map, self.names = {}, []

    def encode(self, col):
        codes, uniques = pd.factorize(col)
        lut = np.empty(len(uniques), dtype=np.int64)
        for i, u in enumerate(uniques):
            if u not in self.map:
                self.map[u] = len(self.names)
                self.names.append(u)
            lut[i] = self.map[u]
        out = lut[codes]
        out[codes < 0] = -1
        return out


def first_seen(df, a, b, known):
    """Rows (one per window, host and new pair a,b) where the pair appears in its first window.

    A pair is new when it was not seen in any earlier window; if several hosts use it in that first window,
    each of them counts it (the stream does the same, so batch and stream agree).
    """
    key = df[a].to_numpy() << 32 | df[b].to_numpy()
    d = df.assign(key=key)
    first = d[d["w"] == d.groupby("key")["w"].transform("min")]
    new = first[~np.isin(first["key"].to_numpy(), known)].drop_duplicates(["w", "h", "key"])
    return new, np.union1d(known, np.unique(key))


def features(df, known_hd, known_ud):
    g = df.groupby(["w", "h"])
    out = pd.DataFrame({"events_src": g.size(), "failures": g["fail"].sum()})
    dd = df.drop_duplicates(["w", "h", "d"]).groupby(["w", "h"]).size().rename("distinct_dst")
    du = df.drop_duplicates(["w", "h", "u"]).groupby(["w", "h"]).size().rename("distinct_user")
    new_hd, known_hd = first_seen(df, "h", "d", known_hd)
    new_ud, known_ud = first_seen(df, "u", "d", known_ud)
    nd = new_hd.groupby(["w", "h"]).size().rename("new_dst")
    nu = new_ud.groupby(["w", "h"]).size().rename("new_user_dst")
    out = pd.concat([out, dd, du, nd, nu], axis=1).fillna(0).astype(np.int32)
    return out.reset_index(), known_hd, known_ud


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=int, default=432000)   # day 5
    ap.add_argument("--end", type=int, default=950400)     # day 11
    ap.add_argument("--out", default="series_big.pkl.gz", help="file name inside data/")
    args = ap.parse_args()

    hosts, users = Ids(), Ids()
    known_hd = known_ud = np.empty(0, dtype=np.int64)
    parts, carry, lines = [], None, 0
    reader = pd.read_csv(os.path.join(DATA, "raw", "auth.txt.gz"), header=None, usecols=[0, 1, 3, 4, 8],
                         names=["t", "user", "_a", "src", "dst", "_b", "_c", "_d", "ok"],
                         dtype=str, chunksize=3_000_000)
    try:
        for chunk in reader:
            t = chunk["t"].astype(np.int64)
            lines += len(chunk)
            last_t = int(t.max())
            chunk = chunk[(t >= args.start) & (t <= args.end)]
            t = t[chunk.index]
            if len(chunk):
                df = pd.DataFrame({
                    "w": (t // WINDOW_S * WINDOW_S).to_numpy(),
                    "h": hosts.encode(chunk["src"]), "d": hosts.encode(chunk["dst"]),
                    "u": users.encode(chunk["user"]), "fail": (chunk["ok"] != "Success").to_numpy(),
                })
                if carry is not None:
                    df = pd.concat([carry, df], ignore_index=True)
                wmax = df["w"].max()
                carry = df[df["w"] == wmax]
                ready = df[df["w"] < wmax]
                if len(ready):
                    f, known_hd, known_ud = features(ready, known_hd, known_ud)
                    parts.append(f)
            print(f"{lines} lines read, last time {last_t}, "
                  f"{sum(len(p) for p in parts)} rows", flush=True)
            if last_t > args.end:
                break
    except EOFError:
        print("auth file ended early, using what was read")
    if carry is not None and len(carry):
        f, known_hd, known_ud = features(carry, known_hd, known_ud)
        parts.append(f)

    series = pd.concat(parts, ignore_index=True).rename(columns={"w": "window_start"})
    series["host"] = np.array(hosts.names, dtype=object)[series["h"].to_numpy()]
    series = series.drop(columns="h")

    red = pd.read_csv(os.path.join(DATA, "raw", "redteam.txt.gz"), header=None,
                      names=["time", "user", "host", "dst_host"])
    red["window_start"] = red["time"] // WINDOW_S * WINDOW_S
    red = red[["window_start", "host"]].drop_duplicates().assign(redteam=1)
    series = series.merge(red, how="left", on=["window_start", "host"]).fillna({"redteam": 0})
    series["redteam"] = series["redteam"].astype(np.int8)
    series = series.sort_values(["host", "window_start"]).reset_index(drop=True)

    out = os.path.join(DATA, args.out)
    series.to_pickle(out)
    print(f"{len(series)} rows, {series['host'].nunique()} hosts, "
          f"{int(series['redteam'].sum())} red-team windows -> {out}")


if __name__ == "__main__":
    main()
