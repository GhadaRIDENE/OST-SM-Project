"""Replay data/lanl_sample.jsonl into the lanl.raw topic as if it were live.

Message, key = host (the source computer):
  timestamp       when the event is replayed (team format, e.g. 2026-11-03T10:15:30Z)
  orig_timestamp  the original LANL time as ISO (LANL seconds counted from 1970-01-01)
  orig_time       the original LANL time in seconds
  dataset         "lanl"
  host, dst_host, user, auth_type, logon_type, orientation, success

--speed 60 replays one minute of data per second. A file ending in .gz is read compressed.
The topic is RAW_TOPIC (env), KAFKA_COMPRESSION (env, e.g. gzip) compresses the messages in Kafka.
"""
import argparse
import gzip
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import DATASET, RAW_TOPIC, iso, producer  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--file", default=os.path.join(here, "..", "..", "data", "lanl_sample.jsonl"))
    ap.add_argument("--speed", type=float, default=60.0)
    args = ap.parse_args()

    prod = producer()
    print(f"replaying {args.file} into {RAW_TOPIC}", flush=True)
    prev, sent = None, 0
    now_sec, now_iso, orig_sec, orig_iso = 0, "", None, ""
    with (gzip.open(args.file, "rt") if args.file.endswith(".gz") else open(args.file)) as f:
        for line in f:
            ev = json.loads(line)
            t = ev.pop("timestamp")  # the sample file stores the original LANL seconds here
            if prev is None:
                prev = t
            if t > prev:
                time.sleep((t - prev) / args.speed)
                prev = t
            sec = int(time.time())
            if sec != now_sec:
                now_sec, now_iso = sec, iso(sec)
            if t != orig_sec:
                orig_sec, orig_iso = t, iso(t)
            msg = {"timestamp": now_iso, "orig_timestamp": orig_iso, "orig_time": t,
                   "dataset": DATASET, **ev}
            prod.send(RAW_TOPIC, key=msg["host"], value=msg)
            sent += 1
            if sent % 500_000 == 0:
                print(f"{sent} events sent to {RAW_TOPIC}, dataset time {orig_iso}", flush=True)
    prod.flush()
    print(f"done: {sent} events sent to {RAW_TOPIC}", flush=True)


if __name__ == "__main__":
    main()
