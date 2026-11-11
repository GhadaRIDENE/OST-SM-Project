"""Stage 1: count events per host in tumbling windows (event time).

Each event is counted twice: for its source computer (role "src", how much a
machine initiates) and for its destination computer (role "dst", how much a
machine is logged into).
"""
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import RAW_TOPIC, RATES_INDEX, RATES_TOPIC, WINDOW_S, consumer, es, producer  # noqa: E402


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def main():
    cons, prod, client = consumer(RAW_TOPIC, "m3-stage1"), producer(), es()
    counts = defaultdict(int)  # (window_start, host, role) -> count
    watermark = 0
    for msg in cons:
        ev = msg.value
        win = int(ev["timestamp"]) // WINDOW_S * WINDOW_S
        counts[(win, ev["host"], "src")] += 1  # machine initiating the login
        if ev.get("dst_host"):
            counts[(win, ev["dst_host"], "dst")] += 1  # machine being logged into
        watermark = max(watermark, win)
        # flush windows that are fully behind the watermark
        for key in [k for k in counts if k[0] < watermark]:
            w, host, role = key
            rate = {"window_start": w, "host": host, "role": role, "count": counts.pop(key)}
            prod.send(RATES_TOPIC, rate)
            client.index(index=RATES_INDEX, document={**rate, "@timestamp": iso(w)})


if __name__ == "__main__":
    main()
