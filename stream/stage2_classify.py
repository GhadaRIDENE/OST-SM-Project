"""Stage 2 (Ghada): model B says for each flow if it is an attack.

Reads network.features and network.host-windows, writes one prediction per flow to
network.predictions-b and one alert per attacker -> victim pair per minute to alerts.raw
(alerts from the "once" version only; the hourly version writes its predictions only).

    python -m stream.stage2_classify                                  # model trained once (Mon-Wed)
    $env:STAGE2_VARIANT="hourly"; python -m stream.stage2_classify    # model retrained every hour
"""
import logging
import os
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd

from common.kafka_io import make_consumer, make_producer, setup_logging
from common.prediction import HOURLY_FOLDER, hourly_model_path, predict_flow_frame
from common.windows import HOST_COLUMNS, HOST_WINDOW_FEATURES, previous_window_end, utc_time

logger = logging.getLogger(__name__)

FEATURES_TOPIC = "network.features"
WINDOWS_TOPIC = "network.host-windows"
OUTPUT_TOPIC = "network.predictions-b"
ALERTS_TOPIC = "alerts.raw"
VARIANT = os.getenv("STAGE2_VARIANT", "once")  # "once" (Mon-Wed) or "hourly" (retrained every hour)
GROUP_ID = f"ghada-stage2-{VARIANT}"
SEND_ALERTS = VARIANT == "once"  # only one version sends alerts, so Luka never gets the same attack twice
ONCE_MODEL = Path("models/model_b_once.joblib")  # the hourly models are in models/hourly/
WINDOW_SIZE = "30s"  # same as stage 1
MAX_WAIT_SECONDS = 30  # a flow waits at most this long for its host window
ALERT_GRACE = pd.Timedelta("10s")  # wait 10 s after a minute ends, for flows that arrive late
IDLE_SECONDS = 10  # no new flow for this long (the replay ended): send the alerts still open


def model_input(flow: dict, window: dict | None) -> dict:
    """The flow's own features plus its host's previous-window traffic (0 if none)."""
    row = dict(flow["features"])
    for name, column in zip(HOST_WINDOW_FEATURES, HOST_COLUMNS):
        row[column] = window.get(name, 0) if window else 0
    return row


class Models:
    """once: the same model for every flow.
    hourly: a flow gets the newest hourly model trained before its own hour started, never a
    later one, so the model never learned from the flow it predicts (even if stage 2 is late)."""

    def __init__(self, variant: str = VARIANT, folder: Path = HOURLY_FOLDER) -> None:
        self.variant = variant
        self.folder = folder
        self.loaded: dict[Path, dict] = {}  # model files already read (about 1 MB each)

    def for_hour(self, hour: pd.Timestamp) -> dict | None:
        """The model for the flows of this hour (None: no hourly model saved yet)."""
        if self.variant == "once":
            path = ONCE_MODEL
        else:
            newest_allowed = hourly_model_path(hour, self.folder).name
            older = [p for p in self.folder.glob("until-*.joblib") if p.name <= newest_allowed]
            path = max(older, default=None)
        if path is None:
            return None
        if path not in self.loaded:
            self.loaded[path] = joblib.load(path)
            logger.info("Loaded %s", path)
        return self.loaded[path]


class HostWindows:
    """The host windows published by stage 1, looked up by (host, window end)."""

    def __init__(self, window: str = WINDOW_SIZE) -> None:
        self.window = window
        self.window_size = pd.Timedelta(window)
        self.by_host_and_end: dict[tuple[str, pd.Timestamp], dict] = {}
        self.published_until: pd.Timestamp | None = None  # latest window end seen

    def add(self, summary: dict) -> None:
        end = pd.Timestamp(summary["window_end"])
        self.by_host_and_end[(summary["host"], end)] = summary
        if self.published_until is None or end > self.published_until:
            self.published_until = end
        # forget windows no waiting flow can need any more
        old = self.published_until - 4 * self.window_size
        for key in [key for key in self.by_host_and_end if key[1] < old]:
            del self.by_host_and_end[key]

    def is_ready(self, flow: dict) -> bool:
        """True when stage 1 has published the flow's previous window (one window of slack)."""
        needed = previous_window_end(flow["orig_timestamp"], self.window) + self.window_size
        return self.published_until is not None and self.published_until >= needed

    def previous_window(self, flow: dict) -> dict | None:
        end = previous_window_end(flow["orig_timestamp"], self.window)
        return self.by_host_and_end.get((flow["src_ip"], end))


def prediction_message(flow: dict, prediction: int, probability: float) -> dict:
    """Same format as Rihem's network.predictions-a, so one Kibana chart compares A and B."""
    now = datetime.now(timezone.utc)
    entered_kafka = utc_time(flow["timestamp"])  # set by Rihem's stage 1
    return {
        "flow_key": flow["flow_key"],
        "model": "B",
        "variant": VARIANT,
        "dataset": flow.get("dataset", "cicids2017"),
        "timestamp": flow["timestamp"],
        "orig_timestamp": flow["orig_timestamp"],
        "predicted_at": now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "latency_ms": int((now - entered_kafka).total_seconds() * 1000),
        "src_ip": flow["src_ip"],
        "dst_ip": flow["dst_ip"],
        "dst_port": flow["dst_port"],
        "protocol": flow["protocol"],
        "prediction": prediction,            # 1 = attack, 0 = normal
        "probability": probability,          # probability of attack
        "label": flow["label"],              # true label, for scoring only
        "is_attack": flow["is_attack"],      # true label, for scoring only
        "correct": int(prediction == flow["is_attack"]),  # its average over time = accuracy
    }


class AlertGroups:
    """Attacks grouped by attacker (src_ip), victim (dst_ip) and minute of the live timestamp.
    Time is read from the flows, not the clock (as in model A): when stage 2 catches up on a
    backlog, the clock would close every minute at once and split its alerts."""

    def __init__(self) -> None:
        self.groups: dict[tuple[str, str, pd.Timestamp], dict] = {}
        self.newest: pd.Timestamp | None = None  # newest live timestamp seen

    def add(self, prediction: dict) -> None:
        """Every flow moves the time forward; only attacks go into a group."""
        flow_time = pd.Timestamp(prediction["timestamp"])
        self.newest = flow_time if self.newest is None else max(self.newest, flow_time)
        if prediction["prediction"] != 1:
            return
        key = (prediction["src_ip"], prediction["dst_ip"], flow_time.floor("min"))
        if key not in self.groups:
            self.groups[key] = {"first": prediction, "count": 0, "score": 0.0,
                                "ports": set(), "true_labels": Counter()}
        group = self.groups[key]
        group["count"] += 1
        group["score"] = max(group["score"], prediction["probability"])  # the highest score
        group["ports"].add(prediction["dst_port"])
        group["true_labels"][prediction["label"]] += 1

    def ready(self, all_groups: bool = False) -> list[dict]:
        """The alerts of the minutes that are over (all of them when stage 2 stops or is idle)."""
        over = [key for key in self.groups
                if all_groups or key[2] + pd.Timedelta("1min") + ALERT_GRACE <= self.newest]
        return [alert_message(*key, self.groups.pop(key)) for key in over]


def alert_message(src_ip: str, dst_ip: str, minute: pd.Timestamp, group: dict) -> dict:
    """Alert in Luka's common/schema.py format, with the same fields as Rihem's model A."""
    first = group["first"]  # the group's first flow
    return {
        "alert_id": f"model_b-{src_ip}-{dst_ip}-{minute:%Y-%m-%dT%H:%M}",
        "timestamp": f"{minute:%Y-%m-%dT%H:%M}:00Z",  # start of the minute, the same as model A
        "source_stage": "model_b",
        "dataset": first["dataset"],
        "host": dst_ip,  # the attacked computer
        "label": "attack",
        "score": group["score"],
        "src_ip": src_ip,
        "dst_ip": dst_ip,
        "dst_port": first["dst_port"],
        "flow_key": first["flow_key"],
        "true_label": group["true_labels"].most_common(1)[0][0],  # the real attack type, only to check the model
        "count": group["count"],  # number of attack flows in this group
        "distinct_dst_ports": len(group["ports"]),  # number of different ports attacked
    }


def main() -> None:
    setup_logging()
    models = Models()
    if VARIANT == "once":
        models.for_hour(None)  # fails now if the model file is missing
    consumer = make_consumer([FEATURES_TOPIC, WINDOWS_TOPIC], GROUP_ID)
    producer = make_producer()
    windows = HostWindows()
    alerts = AlertGroups()
    waiting: list[tuple[dict, float]] = []  # (flow, time it arrived)
    last_flow = time.monotonic()

    def classify(flows: list[dict]) -> None:
        """Classify the flows hour by hour, each hour with its own model."""
        hours = [utc_time(flow["orig_timestamp"]).floor("h") for flow in flows]
        for hour in sorted(set(hours)):
            hour_flows = [flow for flow, flow_hour in zip(flows, hours) if flow_hour == hour]
            model = models.for_hour(hour)
            if model is None:
                logger.info("No hourly model before %s yet: %d flows not classified", hour, len(hour_flows))
                continue
            classify_with(model, hour_flows)

    def classify_with(model: dict, flows: list[dict]) -> None:
        rows = pd.DataFrame([model_input(flow, windows.previous_window(flow)) for flow in flows])
        result = predict_flow_frame(model, rows)  # raises if the model needs a missing column
        for flow, predicted, probability in zip(flows, result["model_b_prediction"], result["attack_probability"]):
            prediction = prediction_message(flow, int(predicted), float(probability))
            producer.send(OUTPUT_TOPIC, key=flow["src_ip"], value=prediction)
            if SEND_ALERTS:
                alerts.add(prediction)
        producer.flush()
        logger.info("Classified %d flows, %d attacks", len(flows), int(result["model_b_prediction"].sum()))

    def send_alerts(all_groups: bool = False) -> None:
        for alert in alerts.ready(all_groups):
            producer.send(ALERTS_TOPIC, key=alert["host"], value=alert)
        producer.flush()

    logger.info("Stage 2 (%s) started: %s + %s -> %s, %s",
                VARIANT, FEATURES_TOPIC, WINDOWS_TOPIC, OUTPUT_TOPIC, ALERTS_TOPIC)
    try:
        while True:
            for records in consumer.poll(timeout_ms=1000, max_records=500).values():
                for record in records:
                    if record.value is None:
                        continue
                    if record.topic == WINDOWS_TOPIC:
                        windows.add(record.value)
                    else:
                        waiting.append((record.value, time.monotonic()))
                        last_flow = time.monotonic()

            now = time.monotonic()
            ready, still_waiting = [], []
            for flow, arrived in waiting:
                if windows.is_ready(flow) or now - arrived >= MAX_WAIT_SECONDS:
                    ready.append(flow)
                else:
                    still_waiting.append((flow, arrived))
            waiting = still_waiting
            classify(ready)
            send_alerts(all_groups=not waiting and now - last_flow >= IDLE_SECONDS)
    except KeyboardInterrupt:
        logger.info("Stopped (Ctrl+C).")
    finally:
        classify([flow for flow, _ in waiting])
        send_alerts(all_groups=True)
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
