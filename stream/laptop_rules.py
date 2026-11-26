import json
import time
from collections import defaultdict, deque
from datetime import datetime, timezone

from common import config
from common.kafka_utils import make_consumer, make_producer, read_json_messages, send_json

WINDOW_SECONDS = 60
LOGIN_FAILURES = 5
GROUP = "laptop-rules"


def event_code(msg):
    winlog = msg.get("winlog") or {}
    return str(winlog.get("event_id") or msg.get("event_code") or "")


def host_of(msg):
    host = msg.get("host") or {}
    return str(host.get("name") or winlog_host(msg) or "unknown")


def winlog_host(msg):
    return (msg.get("winlog") or {}).get("computer_name")


def to_epoch(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def make_alert(msg, code, label, score, bucket):
    host = host_of(msg)
    return {
        "alert_id": f"laptop-{code}-{host}-{bucket}",
        "timestamp": datetime.fromisoformat(msg["@timestamp"].replace("Z", "+00:00"))
             .replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "source_stage": "laptop_rules",
        "dataset": "live",
        "host": host,
        "label": label,
        "score": round(score, 3),
        "count": 1,
    }


def emit(producer, alert):
    send_json(producer, config.TOPIC_ALERTS_RAW, alert)
    producer.flush()


def main():
    consumer = make_consumer(GROUP, [config.TOPIC_RAW_LOGS])
    producer = make_producer()
    failures = defaultdict(deque)  # host -> recent 4625 timestamps (epoch seconds)
    print("laptop rules started: reads beats.raw, writes alerts.raw")
    try:
        for msg in read_json_messages(consumer, timeout=1.0):
            if msg.get("dataset") != "live":
                continue
            code = event_code(msg)
            ts = to_epoch(msg["@timestamp"])
            host = host_of(msg)

            if code == "4625":
                q = failures[host]
                q.append(ts)
                while q and ts - q[0] > WINDOW_SECONDS:
                    q.popleft()
                if len(q) >= LOGIN_FAILURES:
                    emit(producer, make_alert(msg, code, "BruteForce",
                                              min(0.99, 0.5 + 0.05 * len(q)),
                                              int(ts // WINDOW_SECONDS)))
                    q.clear()  # one alert per burst
            elif code == "7045":
                emit(producer, make_alert(msg, code, "NewService", 0.6, int(ts)))
            elif code in ("1116", "1117"):
                emit(producer, make_alert(msg, code, "Malware",
                                          0.9 if code == "1116" else 0.7, int(ts)))
    except KeyboardInterrupt:
        print("Stopping laptop rules")
    finally:
        producer.flush()
        consumer.close()


if __name__ == "__main__":
    main()