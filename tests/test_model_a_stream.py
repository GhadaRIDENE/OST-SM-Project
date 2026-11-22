"""Tests for Rihem's stream part: replay order, stage 1 rules, model A and the alert grouping.
Small made-up flows: no Kafka, no CSVs from data/.
Run: python -m pytest tests/test_model_a_stream.py"""
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from collectors import replay_cicids_kafka as replay
from common.schema import validate_alert
from stream.stage1_features import FeaturePreparer, clean_frame, load_config
from stream.stage2_model_a import AlertGrouper, ModelA

CONFIG = load_config()


def raw_flow(**changes):
    """One raw flow as the replay sends it (CSV column names), every feature column = 1."""
    flow = {column: 1.0 for column in CONFIG["source_columns"]}
    flow.update({"id": 7, "Timestamp": "2017-07-04 09:00:00.000000", "Src IP": "172.16.0.1",
                 "Src Port": 40000, "Dst IP": "192.168.10.50", "Dst Port": 21, "Protocol": 6,
                 "Total Length of Bwd Packet": 1.0, "Bwd Header Length": 1.0, "Label": "BENIGN",
                 "day": "tuesday"})
    flow.update(changes)
    return flow


# ---------- replay ----------
def test_replay_sends_each_day_in_time_order(monkeypatch):
    # The CSVs are not sorted by Timestamp: the replay must sort them
    with tempfile.TemporaryDirectory() as folder:
        pd.DataFrame({"id": [1, 2, 3],
                      "Timestamp": ["2017-07-04 09:00:02", "2017-07-04 09:00:00", "2017-07-04 09:00:01"]}
                     ).to_csv(Path(folder) / "tuesday.csv", index=False)
        monkeypatch.setattr(replay, "DATA_DIR", Path(folder))
        assert replay.load_day("tuesday")["id"].tolist() == [2, 3, 1]


# ---------- stage 1 ----------
def test_stage1_drops_protocol_0_flows():
    assert FeaturePreparer(CONFIG).prepare(raw_flow(Protocol=0)) is None


def test_stage1_attempted_flows_count_as_normal():
    prepare = FeaturePreparer(CONFIG).prepare
    for label, is_attack in [("BENIGN", 0), ("FTP-Patator", 1), ("Botnet - Attempted", 0)]:
        message = prepare(raw_flow(Label=label))
        assert (message["label"], message["is_attack"]) == (label, is_attack)   # label text kept


def test_stage1_message_has_the_25_features_and_cleans_bad_values():
    message = FeaturePreparer(CONFIG).prepare(raw_flow(**{"Flow Bytes/s": float("inf"), "Fwd Header Length": -5.0}))
    assert list(message["features"]) == CONFIG["features"]
    assert message["features"]["flow_bytes_s"] == 0.0          # Infinity -> 0
    assert message["features"]["fwd_header_length"] == 0.0     # negative header length -> 0
    assert message["flow_key"] == "tuesday-7"                   # day + id: id restarts each day
    assert "total_length_of_bwd_packet" not in message["features"]   # for Ghada, never fed to model A
    assert message["total_length_of_bwd_packet"] == 1.0


def test_stage1_stream_and_notebook_rules_agree():
    flows = [raw_flow(id=1, **{"Flow Bytes/s": float("inf")}),
             raw_flow(id=2, **{"Fwd Header Length": -3.0, "Dst Port": 8080}),
             raw_flow(id=3, Protocol=0)]
    stream = [FeaturePreparer(CONFIG).prepare(flow) for flow in flows]
    notebook = clean_frame(pd.DataFrame(flows), CONFIG)
    assert stream[2] is None and len(notebook) == 2             # protocol 0 dropped by both
    for message, (_, row) in zip(stream[:2], notebook.iterrows()):
        assert message["features"] == {name: float(row[name]) for name in CONFIG["features"]}


# ---------- model A ----------
def features(value):
    return {name: float(value) for name in CONFIG["features"]}


def test_model_a_predicts_before_it_sees_the_label():
    # Same flow, opposite true labels: the prediction must be the same
    told_attack, told_normal = ModelA(), ModelA()
    assert told_attack.predict_then_learn(features(1), 1)[:2] == told_normal.predict_then_learn(features(1), 0)[:2]
    assert told_attack.flows_learned == 1


def test_model_a_learns_while_it_runs():
    model = ModelA()
    first = model.predict_then_learn(features(10), 1)   # empty model: cannot know yet
    for _ in range(300):
        model.predict_then_learn(features(0), 0)
        model.predict_then_learn(features(10), 1)
    later = model.predict_then_learn(features(10), 1)
    assert first[0] == 0 and later[0] == 1


def test_model_a_prediction_has_the_fields_ghada_scores():
    message = FeaturePreparer(CONFIG).prepare(raw_flow())
    message.update(timestamp="2026-11-14T10:00:00.000Z", orig_timestamp=message["timestamp"], dataset="cicids2017")
    prediction, alerts = ModelA().process(message, now=datetime(2026, 11, 14, 10, 0, 2, tzinfo=timezone.utc))
    for field in ("flow_key", "model", "orig_timestamp", "prediction", "is_attack", "label", "correct"):
        assert field in prediction   # read by batch/evaluate.py: do not rename
    assert prediction["model"] == "A" and prediction["latency_ms"] == 2000 and alerts == []


def test_model_a_saves_and_continues():
    model = ModelA()
    model.predict_then_learn(features(1), 0)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "model_a.pkl"
        model.save(path)
        assert ModelA.load_or_new(path).flows_learned == 1
        assert ModelA.load_or_new(path, fresh=True).flows_learned == 0   # --fresh ignores the file


# ---------- alert grouping ----------
def at(minute, second):
    return datetime(2026, 11, 14, 10, minute, second, tzinfo=timezone.utc)


def flow_alert(src_ip, port, score, flow_key, true_label="FTP-Patator"):
    return {"alert_id": None, "timestamp": None, "source_stage": "model_a", "dataset": "cicids2017",
            "host": "192.168.10.50", "label": "attack", "score": score, "src_ip": src_ip,
            "dst_ip": "192.168.10.50", "dst_port": port, "flow_key": flow_key, "true_label": true_label}


def test_one_alert_per_attacker_and_victim_per_minute():
    grouper = AlertGrouper(grace_seconds=10)
    grouper.add(flow_alert("172.16.0.1", 21, 0.7, "tuesday-1"), at(0, 5))
    grouper.add(flow_alert("172.16.0.1", 22, 0.9, "tuesday-2"), at(0, 20))
    grouper.add(flow_alert("172.16.0.1", 21, 0.8, "tuesday-3", "BENIGN"), at(0, 40))
    grouper.add(flow_alert("172.16.0.9", 80, 0.6, "tuesday-4"), at(0, 30))   # another attacker
    assert grouper.add(None, at(1, 5)) == []          # minute over, but within the 10 s grace
    alerts = grouper.add(None, at(1, 11))             # a normal flow moves the time on
    assert len(alerts) == 2
    alert = next(a for a in alerts if a["src_ip"] == "172.16.0.1")
    assert alert["alert_id"] == "model_a-172.16.0.1-192.168.10.50-2026-11-14T10:00"
    assert alert["timestamp"] == "2026-11-14T10:00:00Z"   # start of the minute
    assert (alert["count"], alert["score"], alert["distinct_dst_ports"]) == (3, 0.9, 2)
    assert (alert["flow_key"], alert["true_label"]) == ("tuesday-1", "FTP-Patator")   # first flow, majority
    assert alert["label"] == "attack"
    for a in alerts:
        assert validate_alert(a) == (True, "")        # Luka's alert format


def test_open_alerts_are_sent_when_the_stream_stops():
    grouper = AlertGrouper()
    grouper.add(flow_alert("172.16.0.1", 21, 0.7, "friday-1"), at(5, 0))
    assert [a["count"] for a in grouper.close()] == [1]
    assert grouper.close() == []
