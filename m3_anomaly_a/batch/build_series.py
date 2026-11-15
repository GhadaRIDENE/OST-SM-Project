"""Batch step 1: turn the LANL sample into one time series per host (the input of the model).

Stand-in for reading psiem-lanl-events from Elasticsearch (Slim's sink is not there yet):
the same events, read from data/lanl_sample.jsonl.

Output data/series.csv.gz, one row per (host, 10 s window) with at least one event as source:
  window_start   LANL seconds, multiple of 10
  host
  events_src     events the host started (same as stage 1, role "src")
  distinct_dst   how many different computers it authenticated to in the window
  new_dst        destinations in this window that the host had never contacted earlier in the sample
  redteam        1 if a red-team event started from this host in this window (label, never a model input)

Run from anywhere:  python m3_anomaly_a/batch/build_series.py
"""
import os

import pandas as pd

WINDOW_S = 10
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "..", "..", "data")


def main():
    counts, pairs = [], []
    reader = pd.read_json(os.path.join(DATA, "lanl_sample.jsonl"), lines=True, chunksize=500_000)
    for i, chunk in enumerate(reader):
        chunk["window_start"] = chunk["timestamp"] // WINDOW_S * WINDOW_S
        counts.append(chunk.groupby(["window_start", "host"]).size().rename("events_src"))
        # unique (window, host, destination) per chunk; duplicates across chunks are removed at the end
        pairs.append(chunk[["window_start", "host", "dst_host"]].dropna().drop_duplicates())
        print(f"chunk {i + 1} done", flush=True)

    events = pd.concat(counts).groupby(level=[0, 1]).sum().rename("events_src")
    pairs = pd.concat(pairs).drop_duplicates()
    distinct = pairs.groupby(["window_start", "host"]).size().rename("distinct_dst")
    # destinations this host had never contacted before this window (counted from the start of the sample)
    first = pairs.groupby(["host", "dst_host"])["window_start"].transform("min")
    new_dst = pairs[pairs["window_start"] == first].groupby(["window_start", "host"]).size().rename("new_dst")
    series = pd.concat([events, distinct, new_dst], axis=1).fillna({"new_dst": 0}).reset_index()
    series["new_dst"] = series["new_dst"].astype(int)

    red = pd.read_csv(os.path.join(DATA, "redteam_sample.csv"), header=None,
                      names=["time", "user", "host", "dst_host"])
    red["window_start"] = red["time"] // WINDOW_S * WINDOW_S
    red = red[["window_start", "host"]].drop_duplicates().assign(redteam=1)
    series = series.merge(red, how="left", on=["window_start", "host"]).fillna({"redteam": 0})
    series["redteam"] = series["redteam"].astype(int)

    out = os.path.join(DATA, "series.csv.gz")
    series.sort_values(["host", "window_start"]).to_csv(out, index=False)
    print(f"{len(series)} rows, {series['host'].nunique()} hosts, "
          f"{series['redteam'].sum()} red-team windows -> {out}")


if __name__ == "__main__":
    main()
