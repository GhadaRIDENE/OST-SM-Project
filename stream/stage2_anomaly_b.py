"""LANL Anomaly B: replay-oriented Kafka stream detector.

Uses fitted mean-forecast/empirical-calibration parameters from train_real.py.
Input: host.events (normalized LANL records with integer orig_time)
Output: alerts.raw (only anomalous completed host-minute windows)

IMPORTANT: This demo keeps new-(host,destination) history in memory. Start it with
retained events from the BEGINNING of the corresponding training dataset, in
per-host event-time order. Restarting starts a fresh consumer group and replays
all retained events; deterministic alert IDs may be emitted again. For persistent,
production streaming, use checkpointed state, late-data handling and coordinated
Kafka offsets.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from pathlib import Path

import numpy as np

DEFAULT_MODEL = Path("m3_anomaly_b/artifacts/slim_anomaly_b_model.npz")
INPUT_TOPIC = os.getenv("ANOMALY_B_INPUT_TOPIC", "host.events")
OUTPUT_TOPIC = os.getenv("ANOMALY_B_OUTPUT_TOPIC", "alerts.raw")


@dataclass
class HostMinute:
    start: int
    event_count: int = 0
    new_destinations: int = 0


class AnomalyBDetector:
    """Stateful host-minute scorer; no broker required for unit tests."""

    def __init__(self, model_file: str | Path):
        with np.load(model_file, allow_pickle=False) as artifact:
            hosts = artifact["hosts"].tolist()
            forecasts = artifact["expected"].tolist()
            self.expected_by_host = dict(zip(hosts, map(float, forecasts)))
            self.population_expected = float(artifact["population_expected"])
            self.calibration_errors = np.asarray(artifact["calibration_errors"], dtype=float)
            self.threshold = float(artifact["alert_threshold"])
            self.window_seconds = int(artifact["window_seconds"])
            self.test_start = int(artifact["test_start"])
            self.data_start = int(artifact["data_start"]) if "data_start" in artifact.files else None

        if len(self.calibration_errors) == 0:
            raise ValueError("Model artifact has no calibration errors")
        if not np.all(np.diff(self.calibration_errors) >= 0):
            raise ValueError("Calibration errors must be sorted")
        if not 0.0 <= self.threshold <= 1.0:
            raise ValueError("Invalid model threshold")
        if self.window_seconds <= 0:
            raise ValueError("Invalid window size")

        self.seen_pairs: set[tuple[str, str]] = set()
        self.open_minutes: dict[str, HostMinute] = {}
        self.accepted_events = 0
        self.late_events = 0
        self.ignored_events = 0

    def _close(self, host: str, minute: HostMinute) -> dict | None:
        if minute.start < self.test_start:
            return None  # Warm-up: learn pair history without issuing alerts.

        expected = self.expected_by_host.get(host, self.population_expected)
        error = max(0.0, minute.new_destinations - expected)
        score = float(np.searchsorted(self.calibration_errors, error, side="left")
                      / len(self.calibration_errors))
        if score < self.threshold:
            return None

        from common.schema import now_iso, validate_alert

        alert = {
            "alert_id": f"slim-anomaly-b-{host}-{minute.start}",
            "timestamp": now_iso(),  # Alert emission time; orig_time is dataset-relative.
            "source_stage": "anomaly_b",
            "dataset": "lanl",
            "host": host,
            "label": "anomaly",
            "score": round(score, 6),
            "count": minute.event_count,
        }
        valid, reason = validate_alert(alert)
        if not valid:
            raise ValueError(f"Invalid generated alert: {reason}")
        return alert

    def process(self, event: dict) -> list[dict]:
        """Process one event; return alerts for completed host-minutes."""
        if not isinstance(event, dict) or event.get("dataset") != "lanl" or event.get("is_test"):
            self.ignored_events += 1
            return []
        host, dest = event.get("host"), event.get("dst_host")
        if not isinstance(host, str) or not host or not isinstance(dest, str) or not dest:
            raise ValueError("A LANL event needs nonempty host and dst_host")
        raw_time = event.get("orig_time")
        if isinstance(raw_time, bool) or not isinstance(raw_time, (int, float)) or int(raw_time) != raw_time:
            raise ValueError("A LANL event needs an integer orig_time (dataset seconds)")
        sec = int(raw_time)
        if self.data_start is not None and sec < self.data_start:
            self.ignored_events += 1
            return []

        minute_start = (sec // self.window_seconds) * self.window_seconds
        current = self.open_minutes.get(host)
        produced: list[dict] = []
        if current is not None and minute_start < current.start:
            # Historical replay must be in timestamp order *per host*.
            self.late_events += 1
            return produced
        if current is not None and minute_start > current.start:
            alert = self._close(host, current)
            if alert is not None:
                produced.append(alert)
            current = None
        if current is None:
            current = HostMinute(start=minute_start)
            self.open_minutes[host] = current

        current.event_count += 1
        pair = (host, dest)
        if pair not in self.seen_pairs:
            self.seen_pairs.add(pair)
            current.new_destinations += 1
        self.accepted_events += 1
        return produced

    def flush_open_minutes(self) -> list[dict]:
        """Emit final partial windows at the END of a finite replay/demo."""
        alerts = []
        for host, minute in self.open_minutes.items():
            alert = self._close(host, minute)
            if alert is not None:
                alerts.append(alert)
        self.open_minutes.clear()
        return alerts


def main() -> None:
    from confluent_kafka import Consumer, KafkaException, Producer
    from common import config

    model_file = Path(os.getenv("ANOMALY_B_MODEL", str(DEFAULT_MODEL)))
    detector = AnomalyBDetector(model_file)

    # A fresh group is deliberate: state is in-memory and must be rebuilt from
    # the beginning on every demo run. Do not reuse stored offsets with empty state.
    group_id = f"slim-anomaly-b-replay-{uuid.uuid4().hex[:8]}"
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    consumer.subscribe([INPUT_TOPIC])
    alert_count = 0

    def publish(alert: dict) -> None:
        failures = []
        producer.produce(
            OUTPUT_TOPIC,
            key=alert["host"].encode("utf-8"),
            value=json.dumps(alert).encode("utf-8"),
            on_delivery=lambda err, msg: failures.append(err) if err is not None else None,
        )
        if producer.flush(10) != 0 or failures:
            raise RuntimeError(f"Kafka alert delivery failed: {failures}")

    print(f"Stage 2: {INPUT_TOPIC} -> {OUTPUT_TOPIC}", flush=True)
    print(f"Model: {model_file} | scoring after orig_time={detector.test_start}", flush=True)
    print("Replay historical events from the dataset start. Ctrl+C after replay ends.", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            event = json.loads(msg.value().decode("utf-8"))
            for alert in detector.process(event):
                publish(alert)
                alert_count += 1
            if detector.accepted_events and detector.accepted_events % 100_000 == 0:
                print(f"Processed {detector.accepted_events:,} events | sent {alert_count:,} alerts", flush=True)
    except KeyboardInterrupt:
        print("\nEnd-of-replay requested; flushing final host-minute windows...")
        for alert in detector.flush_open_minutes():
            publish(alert)
            alert_count += 1
    finally:
        consumer.close()
        producer.flush(10)
        print(f"Events accepted: {detector.accepted_events:,}")
        print(f"Late/out-of-order events skipped: {detector.late_events:,}")
        print(f"Events ignored: {detector.ignored_events:,}")
        print(f"Anomaly alerts sent: {alert_count:,}")


if __name__ == "__main__":
    main()
