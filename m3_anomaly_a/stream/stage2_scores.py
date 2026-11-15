"""Stage 2: score every closed window of host.rates, host.rates -> host.anomaly-scores-a (+ alerts.raw).

host.anomaly-scores-a message, key = host (one per host, role and closed window, after warm-up):
  timestamp       when stage 2 wrote it (processing time, team format)
  orig_timestamp  start of the window (dataset time as ISO)
  dataset, model ("A"), window_start, host, role, count
  expected        baseline count for this host and role
  z, score        distance from the baseline in std, and the 0..1 anomaly score
  anomaly         true when score >= ALERT_SCORE

Windows with score >= ALERT_SCORE also go to alerts.raw in the team alert format
(alert_id, timestamp, source_stage "anomaly_a", dataset, host, label, score).
Provisional records (final=false) are skipped: the final record for that window replaces them.
"""
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import ALERTS_TOPIC, DATASET, RATES_TOPIC, SCORES_TOPIC, STAGE2_GROUP, consumer, iso, producer  # noqa: E402
from detector import RateDetector  # noqa: E402

ALERT_SCORE = float(os.getenv("ALERT_SCORE", "0.5"))
WARMUP = int(os.getenv("WARMUP_WINDOWS", "30"))


def main():
    cons, prod = consumer(RATES_TOPIC, STAGE2_GROUP), producer()
    det = RateDetector(warmup=WARMUP)
    seen = scored = alerts = 0
    last_print = time.time()
    print(f"stage 2 waiting for windows on {RATES_TOPIC}", flush=True)
    while True:
        batches = cons.poll(timeout_ms=1000, max_records=5000)
        for records in batches.values():
            for msg in records:
                r = msg.value
                if not r["final"]:
                    continue
                seen += 1
                res = det.score(r["host"], r["role"], r["count"])
                if res is None:
                    continue
                scored += 1
                anomaly = res["score"] >= ALERT_SCORE
                now = iso(time.time())
                prod.send(SCORES_TOPIC, key=r["host"], value={
                    "timestamp": now, "orig_timestamp": r["orig_timestamp"], "dataset": DATASET,
                    "model": "A", "window_start": r["window_start"], "host": r["host"],
                    "role": r["role"], "count": r["count"], **res, "anomaly": anomaly,
                })
                if anomaly:
                    alerts += 1
                    prod.send(ALERTS_TOPIC, key=r["host"], value={
                        "alert_id": uuid.uuid4().hex, "timestamp": now, "source_stage": "anomaly_a",
                        "dataset": DATASET, "host": r["host"],
                        "label": f"unusual {r['role']} event rate ({r['count']} vs about {res['expected']})",
                        "score": res["score"],
                    })
        if batches:
            prod.flush()
        if time.time() - last_print >= 10 and batches:
            print(f"windows read: {seen}, scored: {scored}, alerts: {alerts}", flush=True)
            last_print = time.time()


if __name__ == "__main__":
    main()
