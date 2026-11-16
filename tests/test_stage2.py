"""Tests of stage 2, model B on the live flows (Ghada)."""
import json
import tempfile
import unittest
from pathlib import Path

import joblib
import pandas as pd

from common.kafka_io import encode_value
from common.prediction import hourly_model_path
from common.windows import HOST_COLUMNS, HOST_WINDOW_FEATURES
from stream.stage2_classify import AlertGroups, HostWindows, Models, model_input, prediction_message
from tests.test_stage1 import feature_flow


class Stage2Tests(unittest.TestCase):
    def test_flow_gets_its_host_previous_window(self) -> None:
        windows = HostWindows("30s")
        flow = feature_flow(45)
        windows.add({"host": "192.168.10.5", "window_end": "2017-07-03T08:00:30Z",
                     **{name: 3 for name in HOST_WINDOW_FEATURES}})
        self.assertFalse(windows.is_ready(flow))  # waits one window of slack

        windows.add({"host": "other", "window_end": "2017-07-03T08:01:00Z"})

        self.assertTrue(windows.is_ready(flow))
        row = model_input(flow, windows.previous_window(flow))
        self.assertEqual(row["flow_duration"], 100.0)
        self.assertEqual([row[c] for c in HOST_COLUMNS], [3] * len(HOST_COLUMNS))

    def test_host_without_traffic_gets_zeros(self) -> None:
        row = model_input(feature_flow(45), None)
        self.assertEqual([row[c] for c in HOST_COLUMNS], [0] * len(HOST_COLUMNS))

    def test_prediction_has_the_same_fields_as_rihem_model_a(self) -> None:
        prediction = prediction_message(feature_flow(45), 1, 0.9)

        fields = [  # Rihem's network.predictions-a fields, plus `variant`, without rolling_accuracy
            "flow_key", "model", "variant", "dataset", "timestamp", "orig_timestamp", "predicted_at",
            "latency_ms", "src_ip", "dst_ip", "dst_port", "protocol", "prediction",
            "probability", "label", "is_attack", "correct",
        ]
        self.assertEqual(list(prediction), fields)
        self.assertEqual((prediction["model"], prediction["variant"]), ("B", "once"))
        self.assertEqual((prediction["prediction"], prediction["probability"]), (1, 0.9))
        self.assertEqual(prediction["correct"], 0)  # predicted attack, true label is normal
        self.assertEqual(prediction["timestamp"], feature_flow(45)["timestamp"])  # when it entered Kafka
        self.assertRegex(prediction["predicted_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        self.assertGreater(prediction["latency_ms"], 0)
        json.loads(encode_value(prediction))  # can be sent to Kafka

    def test_attacks_are_grouped_per_pair_and_minute(self) -> None:
        alerts = AlertGroups()
        first, second = feature_flow(45), feature_flow(46)               # same pair, same minute
        other_victim = feature_flow(47, dst="10.0.0.9")
        alerts.add(prediction_message(first, 1, 0.7))
        alerts.add(prediction_message(second, 1, 0.9))
        alerts.add(prediction_message(other_victim, 1, 0.8))

        later_flow = {**feature_flow(48), "timestamp": "2026-11-14T15:01:05.000Z"}
        alerts.add(prediction_message(later_flow, 0, 0.1))                # normal flow, 5 s after the minute
        self.assertEqual(alerts.ready(), [])                            # waits 10 s for late flows
        alerts.add(prediction_message({**later_flow, "timestamp": "2026-11-14T15:01:10.000Z"}, 0, 0.1))
        sent = alerts.ready()

        self.assertEqual(len(sent), 2)
        alert = next(a for a in sent if a["host"] == "8.8.8.8")
        self.assertEqual(alert["alert_id"], "model_b-192.168.10.5-8.8.8.8-2026-11-14T15:00")
        self.assertEqual(alert["timestamp"], "2026-11-14T15:00:00Z")  # start of the minute
        self.assertEqual((alert["count"], alert["score"], alert["flow_key"]), (2, 0.9, "monday-45"))
        self.assertEqual(list(alert), [  # the same fields as Rihem's model A alerts
            "alert_id", "timestamp", "source_stage", "dataset", "host", "label", "score", "src_ip",
            "dst_ip", "dst_port", "flow_key", "true_label", "count", "distinct_dst_ports"])
        self.assertEqual((alert["true_label"], alert["distinct_dst_ports"]), ("BENIGN", 1))
        for field in ["alert_id", "timestamp", "source_stage", "dataset", "host", "label", "score"]:
            self.assertNotIn(alert[field], (None, ""), field)  # Luka's fields
        self.assertEqual((alert["source_stage"], alert["label"]), ("model_b", "attack"))
        self.assertEqual(alerts.groups, {})                             # each group sent once

    def test_all_alerts_are_sent_when_stage2_stops(self) -> None:
        alerts = AlertGroups()
        alerts.add(prediction_message(feature_flow(45), 1, 0.9))
        self.assertEqual(alerts.ready(), [])                            # the minute is not over
        self.assertEqual(len(alerts.ready(all_groups=True)), 1)

    def test_hourly_flow_gets_the_newest_model_from_before_its_hour(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for until in ["09", "10", "11"]:
                joblib.dump({"trained_until": until},
                            hourly_model_path(pd.Timestamp(f"2017-07-06 {until}:00", tz="UTC"), Path(folder)))
            models = Models("hourly", Path(folder))

            def model_for(hour: str):
                return models.for_hour(pd.Timestamp(f"2017-07-06 {hour}:00", tz="UTC"))

            self.assertEqual(model_for("10")["trained_until"], "10")  # trained until 10:00, not 11:00
            self.assertEqual(model_for("13")["trained_until"], "11")  # 12:00 not saved yet: the one before
            self.assertIsNone(model_for("08"))                        # no model before 09:00



if __name__ == "__main__":
    unittest.main()
