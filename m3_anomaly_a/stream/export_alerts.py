"""Write the alerts that stage 2 sent to Kafka as a .jsonl file (one JSON alert per line).

Reads ALERTS_TOPIC (env, default alerts.raw) from the start, without a consumer group, keeps the alerts with
source_stage "anomaly_a" and writes them in the order of their alert time. This is the file for Luka when
stage 2 has run on a long replay (see README), e.g. with ALERTS_TOPIC=alerts.test.a.

  python m3_anomaly_a/stream/export_alerts.py out.jsonl
"""
import json
import os
import sys

from kafka import KafkaConsumer, TopicPartition

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from common import ALERTS_TOPIC, KAFKA  # noqa: E402


def main():
    out_path = sys.argv[1] if len(sys.argv) > 1 else "hajer_anomaly_a_final.jsonl"
    cons = KafkaConsumer(bootstrap_servers=KAFKA, group_id=None, enable_auto_commit=False,
                         value_deserializer=lambda b: json.loads(b.decode()))
    parts = [TopicPartition(ALERTS_TOPIC, p) for p in cons.partitions_for_topic(ALERTS_TOPIC)]
    cons.assign(parts)
    cons.seek_to_beginning(*parts)
    end = cons.end_offsets(parts)
    left = {p for p in parts if cons.position(p) < end[p]}
    alerts, n = [], 0
    while left:
        for p, msgs in cons.poll(timeout_ms=1000, max_records=5000).items():
            for m in msgs:
                n += 1
                if m.value.get("source_stage") == "anomaly_a":
                    alerts.append(m.value)
            if cons.position(p) >= end[p]:
                left.discard(p)
    alerts.sort(key=lambda a: a["timestamp"])
    with open(out_path, "w", encoding="utf-8") as f:
        for a in alerts:
            f.write(json.dumps(a) + "\n")
    print(f"read {n} messages from {ALERTS_TOPIC}; wrote {len(alerts)} anomaly_a alerts to {out_path}")


if __name__ == "__main__":
    main()
