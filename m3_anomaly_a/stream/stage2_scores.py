"""Stage 2: score every closed window of host.rates, host.rates -> host.anomaly-scores-a (+ alerts.raw).

Scorer (env SCORER): "autoencoder" (default, the ensemble trained in batch/model_a_final.py, loaded from
MODEL_PATH, default data/model_a_final.joblib) or "ewma" (running-average baseline, no model file).
The autoencoder scores the "src" windows that carry the model features (see windowing.py), so
host.rates must have been written by the current stage 1.

host.anomaly-scores-a message, key = host:
  timestamp       when stage 2 wrote it (processing time, team format)
  orig_timestamp  start of the window (dataset time as ISO)
  dataset, model ("A"), method ("autoencoder" / "ewma"), window_start, host, role, count
  score           0..1, higher = more unusual (autoencoder: share of training windows with a smaller
                  error, fine in the tail: 0.9999 = most unusual 0.01%; ewma: see detector.py)
  anomaly         true when score >= ALERT_SCORE
  autoencoder adds `error`; ewma adds `expected` and `z`

Windows with anomaly=true (score >= ALERT_SCORE) feed the alerter (alerting.py): one alert per host and day
goes to alerts.raw, in the team alert format (alert_id, timestamp, source_stage "anomaly_a", dataset, host,
label, score, count), when the host has had anomalies in ALERT_HOURS (default 2) different hours of that day.
score = best score of the day so far, count = number of such hours at that moment.
No alerts are sent in the first WARMUP_S seconds of dataset time of the stream (env WARMUP_S, default from the
model: one day), because every host looks new then; scores are still written.
Provisional records (final=false) are skipped: the final record for that window replaces them.
Env ALERT_SCORE sets the alert threshold (default: the one saved with the model; ewma 0.5); a value
above 1 writes scores only and no alerts.
"""
import os
import sys
import time
import uuid

import joblib

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import (ALERTS_TOPIC, DATASET, MODEL_PATH, RATES_TOPIC, SCORES_TOPIC, STAGE2_GROUP,  # noqa: E402
                    consumer, iso, producer)
from ae_scorer import AutoencoderScorer, EwmaScorer  # noqa: E402
from alerting import HostDayAlerter  # noqa: E402


def make_scorer():
    name = os.getenv("SCORER", "autoencoder")
    if name == "ewma":
        return EwmaScorer(warmup=int(os.getenv("WARMUP_WINDOWS", "30")))
    if name == "autoencoder":
        return AutoencoderScorer(joblib.load(MODEL_PATH))
    raise SystemExit(f"unknown SCORER {name!r}: use autoencoder or ewma")


def main():
    scorer = make_scorer()
    alert_score = float(os.getenv("ALERT_SCORE", scorer.default_alert_score))
    cons, prod = consumer(RATES_TOPIC, STAGE2_GROUP), producer()
    seen = scored = alerts = 0
    alerter = HostDayAlerter(int(os.getenv("ALERT_HOURS", "2")))
    warmup_s = float(os.getenv("WARMUP_S", scorer.warmup_s))
    first_window = None
    last_print = time.time()
    print(f"stage 2 ({scorer.name}, alert score >= {alert_score}) waiting for windows on {RATES_TOPIC}",
          flush=True)
    while True:
        batches = cons.poll(timeout_ms=1000, max_records=5000)
        items = [m.value for records in batches.values() for m in records if m.value["final"]]
        seen += len(items)
        for r, res in zip(items, scorer.score_many(items)):
            if res is None:
                continue
            scored += 1
            first_window = r["window_start"] if first_window is None else min(first_window, r["window_start"])
            anomaly = res["score"] >= alert_score and r["window_start"] >= first_window + warmup_s
            now = iso(time.time())
            prod.send(SCORES_TOPIC, key=r["host"], value={
                "timestamp": now, "orig_timestamp": r["orig_timestamp"], "dataset": DATASET,
                "model": "A", "method": scorer.name, "window_start": r["window_start"],
                "host": r["host"], "role": r["role"], "count": r["count"], **res, "anomaly": anomaly,
            })
            hit = alerter.add(r["host"], r["window_start"], res["score"]) if anomaly else None
            if hit:
                alerts += 1
                prod.send(ALERTS_TOPIC, key=r["host"], value={
                    "alert_id": uuid.uuid4().hex, "timestamp": now, "source_stage": "anomaly_a",
                    "dataset": DATASET, "host": r["host"],
                    "label": f"unusual activity in {hit['hours']} different hours of one day "
                             f"(latest window: {r['count']} events)",
                    "score": hit["score"], "count": hit["hours"],
                })
        if batches:
            prod.flush()
        if time.time() - last_print >= 10 and batches:
            print(f"windows read: {seen}, scored: {scored}, alerts: {alerts}", flush=True)
            last_print = time.time()


if __name__ == "__main__":
    main()
