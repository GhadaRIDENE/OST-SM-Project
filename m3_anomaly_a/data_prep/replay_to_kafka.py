"""Replay data/lanl_sample.jsonl into the events.raw topic as if it were live.

LANL timestamps are seconds from an arbitrary start, so they are shifted to
start at the current time. --speed 60 replays one minute of data per second.
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import RAW_TOPIC, producer  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default=os.path.join("..", "..", "data", "lanl_sample.jsonl"))
    ap.add_argument("--speed", type=float, default=60.0)
    args = ap.parse_args()

    prod = producer()
    base = int(time.time())
    t0 = prev = None
    with open(args.file) as f:
        for line in f:
            ev = json.loads(line)
            if t0 is None:
                t0 = prev = ev["timestamp"]
            if ev["timestamp"] > prev:
                time.sleep((ev["timestamp"] - prev) / args.speed)
                prev = ev["timestamp"]
            ev["timestamp"] = base + (ev["timestamp"] - t0)
            prod.send(RAW_TOPIC, ev)
    prod.flush()


if __name__ == "__main__":
    main()
