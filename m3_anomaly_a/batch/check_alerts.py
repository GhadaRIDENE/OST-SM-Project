"""Check an alert .jsonl file against the LANL red-team labels: format, precision and recall.

  python m3_anomaly_a/batch/check_alerts.py data/anomaly_a_hostdays_test.jsonl            (one alert per host and day)
  python m3_anomaly_a/batch/check_alerts.py data/anomaly_a_alerts_test.jsonl --by hour    (one alert per host-hour file)

Needs data/raw/redteam.txt.gz. Labelled red-team activity = (host, day or hour) pairs with a red-team event
whose time lies in the days covered by the alerts. An alert is a hit when its host has such activity in its
day (or hour).
  precision  share of alerts that are hits
  recall     share of the red-team host-days (or host-hours) that have an alert
"""
import argparse
import gzip
import json
import os
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REQUIRED = ["alert_id", "timestamp", "source_stage", "dataset", "host", "label", "score"]


def epoch(text):
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("alerts")
    ap.add_argument("--by", choices=["day", "hour"], default="day")
    args = ap.parse_args()
    size = 86400 if args.by == "day" else 3600

    alerts = [json.loads(line) for line in open(args.alerts, encoding="utf-8") if line.strip()]
    bad = [a for a in alerts if any(a.get(k) in (None, "") for k in REQUIRED) or not 0 <= a["score"] <= 1]
    if not alerts:
        raise SystemExit(f"{args.alerts} has no alerts: stage 2 sent none, or the export read an empty topic")
    times = [epoch(a["timestamp"]) for a in alerts]
    lo, hi = min(times) // 86400 * 86400, (max(times) // 86400 + 1) * 86400
    print(f"alerts: {len(alerts)}, hosts: {len({a['host'] for a in alerts})}, bad format: {len(bad)}, "
          f"days covered: {lo // 86400} to {hi // 86400 - 1}")

    red = set()
    with gzip.open(os.path.join(HERE, "..", "..", "data", "raw", "redteam.txt.gz"), "rt") as f:
        for line in f:
            t, _user, host, _dst = line.strip().split(",")
            if lo <= int(t) < hi:
                red.add((host, int(t) // size))
    flagged = {(a["host"], t // size) for a, t in zip(alerts, times)}
    hits = [k for k in flagged if k in red]
    red_hosts = {h for h, _ in red}
    print(f"red-team {args.by}s with activity in these days: {len(red)}, on {len(red_hosts)} hosts")
    print(f"precision: {len(hits)} of {len(flagged)} alerts are on red-team activity ({len(hits) / len(flagged):.2%})")
    print(f"recall:    {len(hits)} of {len(red)} red-team {args.by}s have an alert ({len(hits) / len(red):.0%}); "
          f"hosts found: {len({h for h, _ in hits})} of {len(red_hosts)} ({', '.join(sorted({h for h, _ in hits}))})")


if __name__ == "__main__":
    main()
