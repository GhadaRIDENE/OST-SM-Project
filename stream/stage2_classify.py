"""Stage 2 (Ghada): model B decides for each flow (network.features) if it is an attack,
using also its computer's previous 30 s window (network.host-windows). Every answer goes
to network.predictions-b; attacks are also grouped into alerts (alerts.raw), one per
attacker -> victim pair per minute.   Run: python -m stream.stage2_classify
STAGE2_VARIANT=once uses models/model_b_once.joblib; hourly uses model_b_hourly.joblib,
which is reloaded each time the hourly retraining saves a newer one."""
import logging
import os
import time
from collections import Counter
from datetime import datetime, timezone

import joblib
import pandas as pd

from common.kafka_io import make_consumer, make_producer, setup_logging
from common.prediction import predict_flow_frame
from common.windows import HOST_COLUMNS, HOST_WINDOW_FEATURES, previous_window_end

logger = logging.getLogger(__name__)

FEATURES_TOPIC = os.getenv("STAGE2_FEATURES_TOPIC", "network.features")
WINDOWS_TOPIC = os.getenv("STAGE2_WINDOWS_TOPIC", "network.host-windows")
OUTPUT_TOPIC = os.getenv("STAGE2_OUTPUT_TOPIC", "network.predictions-b")
ALERTS_TOPIC = os.getenv("STAGE2_ALERTS_TOPIC", "alerts.raw")
VARIANT = os.getenv("STAGE2_VARIANT", "once")  # "once" (Mon-Wed) or "hourly" (retrained every hour)
GROUP_ID = os.getenv("STAGE2_GROUP_ID", f"ghada-stage2-{VARIANT}")
MODEL_PATH = os.getenv("STAGE2_MODEL", f"models/model_b_{VARIANT}.joblib")
WINDOW_SIZE = os.getenv("STAGE1_WINDOW_SIZE", "30s")  # same as stage 1
MAX_WAIT_SECONDS = float(os.getenv("STAGE2_MAX_WAIT", "30"))
ALERT_GRACE = pd.Timedelta("10s")  # a minute is over once a flow 10 s after its end is seen (as model A)
IDLE_SECONDS = 10  # no new flow for this long (the replay ended): send the alerts still open


def model_input(flow: dict, window: dict | None) -> dict:
    """The flow's own features plus its host's previous-window traffic (0 if none)."""
    row = dict(flow["features"])
    for name, column in zip(HOST_WINDOW_FEATURES, HOST_COLUMNS):
        row[column] = window.get(name, 0) if window else 0
    return row


class ModelFile:
    """The model saved by the training; loaded again whenever a newer file is saved."""

    def __init__(self, path: str = MODEL_PATH) -> None:
        self.path = path
        self.saved_at: float | None = None
        self.model: dict | None = None

    def latest(self) -> dict:
        saved_at = os.path.getmtime(self.path)
        if saved_at != self.saved_at:
            self.model, self.saved_at = joblib.load(self.path), saved_at
            logger.info("Loaded %s (trained until %s)", self.path, self.model.get("trained_until"))
        return self.model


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
    entered_kafka = pd.to_datetime(flow["timestamp"], utc=True)  # set by Rihem's stage 1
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
        "true_label": group["true_labels"].most_common(1)[0][0],  # for scoring only
        "count": group["count"],  # attack flows from src_ip to dst_ip in this minute
        "distinct_dst_ports": len(group["ports"]),  # many ports = looks like a port scan
    }


def main() -> None:
    setup_logging()
    model_file = ModelFile()
    model_file.latest()  # fails now if the model file is missing
    consumer = make_consumer([FEATURES_TOPIC, WINDOWS_TOPIC], GROUP_ID)
    producer = make_producer()
    windows = HostWindows()
    alerts = AlertGroups()
    waiting: list[tuple[dict, float]] = []  # (flow, time it arrived)
    last_flow = time.monotonic()

    def classify(flows: list[dict]) -> None:
        if not flows:
            return
        rows = pd.DataFrame([model_input(flow, windows.previous_window(flow)) for flow in flows])
        result = predict_flow_frame(model_file.latest(), rows)  # raises if the model needs a missing column
        for flow, predicted, probability in zip(flows, result["model_b_prediction"], result["attack_probability"]):
            prediction = prediction_message(flow, int(predicted), float(probability))
            producer.send(OUTPUT_TOPIC, key=flow["src_ip"], value=prediction)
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
