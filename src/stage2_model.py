"""Stage 2: classify network flows normal / attack with model A (online: it keeps learning).

Model A is an Adaptive Random Forest (ARF, Gomes et al. 2017) from River, chosen over a
Hoeffding Adaptive Tree on Tuesday + Wednesday (see PIPELINE1_OVERVIEW.md).

For every flow, "test-then-train":
1. predict: probability that the flow is an attack; "attack" if it is >= the threshold;
2. learn: then learn from the true label (`is_attack`), so the score is measured before
   the model has seen the answer.

This file has no Kafka code, so it can be tested on the CSVs. `stage2_stream.py` runs it on Kafka.
- `ModelA.predict_then_learn(features, is_attack)`: the model step for one flow.
- `ModelA.process(message)`: one `network.features` message in -> the prediction message
  (for `network.predictions-a`) and the list of finished alerts (for `alerts.raw`, Luka's format).
- `ModelA.load_or_new(fresh)`: the saved model, or a new empty one (no file yet, or fresh=True).

Alerts are grouped (agreed with Luka and Ghada): one alert per attacker -> victim pair
(`src_ip` -> `dst_ip`) per minute of live `timestamp`, with `count` = number of flows predicted
as attack. Without grouping, a port scan alone would give tens of thousands of alerts.
Predictions stay one per flow, so the scores are not affected.
"""
import os
import pickle
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from river import forest

MODEL_FILE = Path(__file__).resolve().parent.parent / "models" / "model_a.pkl"
MODEL = "A"
SOURCE_STAGE = "model_a"      # Luka's schema: model_a, model_b, anomaly_a, anomaly_b
THRESHOLD = 0.5
WINDOW = 1000                 # rolling accuracy over the last 1,000 flows
GRACE_SECONDS = 10            # wait this long after a minute ends before sending its alerts


def new_model():
    """The ARF used in the model comparison: 10 trees, fixed seed so runs can be repeated."""
    return forest.ARFClassifier(n_models=10, seed=42)


def iso_utc(moment):
    """datetime -> '2026-11-14T15:12:14.851Z' (team rule: ISO 8601, UTC)"""
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class RollingAccuracy:
    """Share of correct predictions over the last `window` flows."""

    def __init__(self, window=WINDOW):
        self.last = deque(maxlen=window)
        self.correct = 0

    def add(self, correct):
        if len(self.last) == self.last.maxlen:
            self.correct -= self.last[0]
        self.last.append(correct)
        self.correct += correct

    @property
    def value(self):
        return self.correct / len(self.last) if self.last else None


class AlertGrouper:
    """Groups flow alerts into one alert per attacker -> victim pair per minute.

    "A minute is over" is judged by the flows' own live `timestamp`, not by the computer's
    clock: when stage 2 catches up on a backlog, the clock is far ahead of the flows and
    would close every group at once. The 3 Kafka partitions can deliver flows slightly out
    of order, so a minute is closed only once a flow GRACE_SECONDS after its end has been seen.
    A flow that still arrives later starts a new group with the same `alert_id`, which Luka
    drops as a repeat (its count is lost; rare).
    """

    def __init__(self, grace_seconds=GRACE_SECONDS):
        self.grace = timedelta(seconds=grace_seconds)
        self.open = {}              # (src_ip, dst_ip, minute start) -> group being filled
        self.newest = None          # newest live timestamp seen
        self.closed_before = None   # minutes starting before this have been sent

    def add(self, flow_alert, entered):
        """flow_alert: the alert for one flow predicted as attack, or None for the other flows
        (they still move the time forward). entered: the flow's live time (datetime, UTC).
        Returns the alerts of the minutes that are now over."""
        if flow_alert is not None:
            minute = entered.replace(second=0, microsecond=0)
            key = (flow_alert["src_ip"], flow_alert["dst_ip"], minute)
            group = self.open.get(key)
            if group is None:   # the group's first flow gives flow_key and dst_port
                group = self.open[key] = {"alert": dict(flow_alert), "count": 0,
                                          "ports": set(), "true_labels": Counter()}
            group["count"] += 1
            group["alert"]["score"] = max(group["alert"]["score"], flow_alert["score"])
            group["ports"].add(flow_alert["dst_port"])
            group["true_labels"][flow_alert["true_label"]] += 1

        if self.newest is None or entered > self.newest:
            self.newest = entered
        boundary = (self.newest - self.grace).replace(second=0, microsecond=0)
        if boundary == self.closed_before:   # no minute has ended since the last check
            return []
        self.closed_before = boundary
        return self.close(boundary)

    def close(self, before=None):
        """The finished alerts of the minutes starting before `before` (None = all open groups)."""
        keys = sorted((key for key in self.open if before is None or key[2] < before), key=lambda k: k[2])
        return [self._finish(key, self.open.pop(key)) for key in keys]

    @staticmethod
    def _finish(key, group):
        src_ip, dst_ip, minute = key
        alert = group["alert"]
        minute_text = minute.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M")   # agreed with Ghada
        alert["alert_id"] = f"{SOURCE_STAGE}-{src_ip}-{dst_ip}-{minute_text}"     # same pair + minute -> same id
        alert["timestamp"] = f"{minute_text}:00Z"             # start of the minute: the same for model A and B
        alert["count"] = group["count"]                       # flows predicted as attack in this minute
        alert["distinct_dst_ports"] = len(group["ports"])     # many ports = looks like a port scan
        alert["true_label"] = group["true_labels"].most_common(1)[0][0]   # for scoring only
        return alert


class ModelA:
    def __init__(self, threshold=THRESHOLD, window=WINDOW):
        self.model = new_model()
        self.threshold = threshold
        self.rolling = RollingAccuracy(window)
        self.alerts = AlertGrouper()   # saved with the model, so a restart keeps the open groups
        self.flows_learned = 0

    # ---- the model step ----
    def predict_then_learn(self, features, is_attack):
        """features: {name: number}; is_attack: true label (0/1), used only AFTER predicting.
        Returns (prediction 0/1, probability of attack, correct 0/1)."""
        probability = self.model.predict_proba_one(features).get(1, 0.0)   # empty model -> 0.0
        prediction = int(probability >= self.threshold)
        self.model.learn_one(features, int(is_attack))
        self.flows_learned += 1
        correct = int(prediction == is_attack)
        self.rolling.add(correct)
        return prediction, probability, correct

    # ---- one Kafka message in, outputs out ----
    def process(self, message, now=None):
        """message: one `network.features` message (from stage 1).
        Returns (prediction message, list of finished alerts, often empty)."""
        prediction, probability, correct = self.predict_then_learn(message["features"], message["is_attack"])
        now = now or datetime.now(timezone.utc)
        # "...Z" -> "...+00:00": Python before 3.11 cannot read the "Z" (UTC) ending
        entered = datetime.fromisoformat(message["timestamp"].replace("Z", "+00:00"))
        latency_ms = round((now - entered).total_seconds() * 1000)

        result = {
            "flow_key": message["flow_key"],
            "model": MODEL,
            "dataset": message.get("dataset", "cicids2017"),
            "timestamp": message["timestamp"],             # when the flow entered Kafka (live time)
            "orig_timestamp": message.get("orig_timestamp"),
            "predicted_at": iso_utc(now),
            "latency_ms": latency_ms,
            "src_ip": message["src_ip"],
            "dst_ip": message["dst_ip"],
            "dst_port": message["dst_port"],
            "protocol": message["protocol"],
            "prediction": prediction,
            "probability": round(probability, 4),
            "label": message["label"],                     # true label text, for scoring only
            "is_attack": message["is_attack"],
            "correct": correct,
            "rolling_accuracy": round(self.rolling.value, 4),
        }

        flow_alert = None
        if prediction == 1:
            flow_alert = {   # Luka's alert format (common/schema.py): required fields first
                "alert_id": None,                          # set by AlertGrouper: pair + minute
                "timestamp": None,                         # set by AlertGrouper: start of the minute
                "source_stage": SOURCE_STAGE,
                "dataset": result["dataset"],
                "host": message["dst_ip"],                 # the attacked machine: Luka groups incidents per host
                "label": "attack",                         # model A only says normal / attack (type: Batch 2, later)
                "score": result["probability"],            # becomes the highest score of the group
                "src_ip": message["src_ip"],
                "dst_ip": message["dst_ip"],
                "dst_port": message["dst_port"],           # the group's first flow
                "flow_key": message["flow_key"],           # the group's first flow
                "true_label": message["label"],            # for scoring only, never used by the model
            }
        return result, self.alerts.add(flow_alert, entered)

    # ---- saving, so a restart continues with what the model has learned ----
    def save(self, path=MODEL_FILE):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        with open(temporary, "wb") as f:
            pickle.dump(self, f)
        os.replace(temporary, path)   # a crash while saving never leaves a half-written file

    @staticmethod
    def load(path=MODEL_FILE):
        with open(path, "rb") as f:
            return pickle.load(f)

    @staticmethod
    def load_or_new(path=MODEL_FILE, fresh=False):
        """The saved model if there is one, else a new empty one.
        fresh=True always starts empty (final run: a file left by a test run must not be used)."""
        if not fresh and Path(path).exists():
            return ModelA.load(path)
        return ModelA()
