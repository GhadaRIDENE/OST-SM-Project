"""Stage 1: count events per host in tumbling windows (dataset time), lanl.raw -> host.rates.

Each event is counted twice: for its source computer (role "src") and its
destination computer (role "dst"). Windows are 10 s of dataset time (`orig_time`).

host.rates message, key = host:
  timestamp       when stage 1 wrote it (processing time, team format)
  orig_timestamp  start of the window, dataset time as ISO (LANL seconds counted from 1970-01-01)
  window_start    the same, in seconds
  dataset, host, role ("src"/"dst"), count
  distinct_dst, new_dst, windows_since_last, windows_seen
                  only on role "src" records with count > 0: the features of the batch model
                  (see windowing.py)
  final          true when the window is closed; false for the snapshot written when the stream
                  goes quiet. A final=true record for the same window may follow and replaces it.
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import DATASET, RAW_TOPIC, RATES_TOPIC, STAGE1_GROUP, WINDOW_S, consumer, iso, producer  # noqa: E402
from windowing import Windower  # noqa: E402

# Hosts with at least this many events so far also get zero counts in quiet windows.
MIN_EVENTS_FOR_ZEROS = int(os.getenv("MIN_EVENTS_FOR_ZEROS", "1000"))
IDLE_FLUSH_S = float(os.getenv("IDLE_FLUSH_S", "5"))


def publish(recs, prod):
    now = iso(time.time())
    for r in recs:
        prod.send(RATES_TOPIC, key=r["host"], value={
            "timestamp": now, "orig_timestamp": iso(r["window_start"]), "dataset": DATASET, **r,
        })
    prod.flush()


def main():
    cons, prod = consumer(RAW_TOPIC, STAGE1_GROUP), producer()
    parts = cons.partitions_for_topic(RAW_TOPIC)
    win = Windower(WINDOW_S, MIN_EVENTS_FOR_ZEROS, partitions=len(parts) if parts else 1)
    last_msg, idle_flushed = time.time(), True
    print(f"stage 1 waiting for events on {RAW_TOPIC}", flush=True)
    while True:
        batches = cons.poll(timeout_ms=1000, max_records=5000)
        if batches:
            for records in batches.values():
                for msg in records:
                    win.add(msg.value, msg.partition)
            recs = win.pop_finished()
            if recs:
                publish(recs, prod)
                print(f"closed windows up to {iso(win.next_flush - WINDOW_S)}: {len(recs)} records"
                      f" (late events dropped: {win.late})", flush=True)
            last_msg, idle_flushed = time.time(), False
        elif not idle_flushed and time.time() - last_msg >= IDLE_FLUSH_S:
            recs = win.snapshot_open()
            publish(recs, prod)
            idle_flushed = True
            print(f"stream idle: wrote open window ({len(recs)} records, final=false)", flush=True)


if __name__ == "__main__":
    main()
