"""Tests of Batch 2, the training of model B (Ghada)."""
import tempfile
import unittest
from pathlib import Path

import joblib
import pandas as pd

from batch.training import (flows_from_documents, flows_query, sample_normal_flows, split_per_day_and_label,
                            train_model)
from common.prediction import predict_flow_frame
from common.windows import HOST_COLUMNS, add_previous_host_windows, aggregate_host_windows
from stream.stage1_features import load_config

FEATURES = load_config()["features"]  # Rihem's 25 features


def stored_documents(labels: list[str], flows_per_day: int = 20) -> list[dict]:
    """Flows over 5 days as the sink stores them in Elasticsearch (network.features messages)."""
    documents = []
    for day in range(5):
        for number in range(flows_per_day):
            label = labels[number % len(labels)]
            attack = label != "BENIGN" and not label.endswith(" - Attempted")
            features = {name: float(number % 7) for name in FEATURES}
            features["syn_flag_count"] = 1.0 if attack else 0.0
            documents.append({
                "flow_key": f"day{day}-{number}",
                "src_ip": "10.0.0.66" if attack else "192.168.10.5",
                "dst_ip": f"192.168.10.{number % 5}",
                "dst_port": 80 if attack else 443,
                "orig_timestamp": f"2017-07-{3 + day:02d}T10:00:{number * 2:02d}",
                "label": label,
                "is_attack": int(attack),
                "features": features,
                "total_length_of_bwd_packet": 50.0,
            })
    return documents


class SplitTests(unittest.TestCase):
    def flows(self, labels: list[str], times: list[str]) -> pd.DataFrame:
        return pd.DataFrame({"label": labels, "is_attack": [int(l != "BENIGN") for l in labels],
                             "orig_timestamp": pd.to_datetime(times, utc=True)})

    def test_first_70_percent_of_each_day_and_label_is_for_training(self) -> None:
        times = [f"2017-07-0{day} 10:00:{second:02d}" for day in (3, 4) for second in range(10)]
        flows = self.flows(["BENIGN", "DoS"] * 10, times)

        is_train = split_per_day_and_label(flows)

        for (day, label), rows in flows.groupby([flows["orig_timestamp"].dt.date, "label"]):
            train, test = rows[is_train[rows.index]], rows[~is_train[rows.index]]
            self.assertEqual((len(train), len(test)), (4, 1))  # 70% of 5 rows: 4 rows (3.5 rounded up)
            self.assertLess(train["orig_timestamp"].max(), test["orig_timestamp"].min())

    def test_sampling_keeps_every_attack_and_limits_normal_flows_per_hour(self) -> None:
        times = [f"2017-07-03 {hour}:00:{second:02d}" for hour in (10, 11) for second in range(10)]
        flows = self.flows(["BENIGN"] * 8 + ["DoS"] * 2 + ["BENIGN"] * 10, times)

        sample = sample_normal_flows(flows, per_hour=3)

        self.assertEqual(len(sample[sample["is_attack"] == 1]), 2)
        self.assertEqual(sample[sample["is_attack"] == 0]["orig_timestamp"].dt.hour.value_counts().to_dict(),
                         {10: 3, 11: 3})
        self.assertTrue(sample.index.is_monotonic_increasing)  # still in time order


class HostWindowTests(unittest.TestCase):
    def flow(self, time: str, src: str = "host-a", dst: str = "host-b", port: int = 80, **values) -> dict:
        row = {
            "src_ip": src, "dst_ip": dst, "dst_port": port, "orig_timestamp": time,
            "flow_duration": 10.0, "syn_flag_count": 0.0, "rst_flag_count": 0.0,
            "total_fwd_packet": 1.0, "total_bwd_packets": 2.0,
            "total_length_of_fwd_packet": 100.0, "total_length_of_bwd_packet": 50.0,
        }
        row.update(values)
        return row

    def test_aggregate_host_windows_computes_window_features(self) -> None:
        flows = pd.DataFrame([
            self.flow("2017-07-07 10:00:00", flow_duration=10.0, syn_flag_count=1.0),
            self.flow("2017-07-07 10:00:20", dst="host-c", port=443, flow_duration=20.0, rst_flag_count=1.0),
            self.flow("2017-07-07 10:00:35", dst="host-c", port=443),
        ])

        result = aggregate_host_windows(flows)

        self.assertEqual(len(result), 2)
        first = result.iloc[0]
        self.assertEqual(first["flow_count"], 2)
        self.assertEqual(first["flow_duration_mean"], 15)
        self.assertEqual(first["total_packets"], 6)
        self.assertEqual(first["total_bytes"], 300)
        self.assertEqual(first["distinct_peer_ips"], 2)
        self.assertEqual(first["distinct_peer_ports"], 2)
        self.assertEqual(first["syn_flag_count"], 1)
        self.assertEqual(first["rst_flag_count"], 1)

    def test_each_flow_gets_its_host_previous_window(self) -> None:
        flows = pd.DataFrame([
            self.flow("2017-07-07 10:00:01"),
            self.flow("2017-07-07 10:00:10", dst="host-c"),
            self.flow("2017-07-07 10:00:45"),                 # previous window: 10:00:00-10:00:30
            self.flow("2017-07-07 10:00:46", src="host-z"),   # its host had no earlier traffic
        ])

        result = add_previous_host_windows(flows)

        self.assertEqual(result["host_flow_count"].tolist(), [0, 0, 2, 0])
        self.assertEqual(result.loc[2, "host_distinct_peer_ips"], 2)
        self.assertEqual(len(result), len(flows))


class TrainingTests(unittest.TestCase):
    def train(self, labels: list[str], task: str, mode: str = "evaluate",
              host_windows: bool = True) -> tuple[str, dict, pd.DataFrame]:
        flows = flows_from_documents(stored_documents(labels))
        with tempfile.TemporaryDirectory() as folder:
            model_path = Path(folder) / "model.joblib"
            report = train_model(flows, model_path, task, mode, host_windows)
            model = joblib.load(model_path)
        return report, model, flows

    def test_query_can_keep_only_the_attack_flows(self) -> None:
        end = pd.Timestamp("2017-07-06", tz="UTC")
        self.assertEqual(flows_query(end=end, attacks_only=True)["query"]["bool"]["filter"], [
            {"range": {"orig_timestamp": {"lt": "2017-07-06T00:00:00+00:00"}}},
            {"term": {"is_attack": 1}},
        ])
        self.assertEqual(flows_query()["query"]["bool"]["filter"], [])  # every stored flow

    def test_stored_flows_get_the_features_as_columns(self) -> None:
        flows = flows_from_documents(stored_documents(["BENIGN", "DoS"]))

        self.assertEqual(len(flows), 100)
        self.assertNotIn("features", flows.columns)
        self.assertTrue(set(FEATURES) <= set(flows.columns))
        self.assertEqual(flows.loc[0, "total_length_of_bwd_packet"], 50.0)
        self.assertEqual(str(flows["orig_timestamp"].dt.tz), "UTC")

    def test_binary_model_uses_rihem_features_plus_host_windows(self) -> None:
        report, model, flows = self.train(["BENIGN", "DoS"], "binary")

        self.assertEqual(model["feature_columns"], FEATURES + HOST_COLUMNS)
        self.assertIn("Recall per attack type", report)
        self.assertIn("false alarms", report)
        predictions = predict_flow_frame(model, add_previous_host_windows(flows))
        self.assertEqual(len(predictions), len(flows))
        self.assertIn("attack_probability", predictions.columns)

    def test_binary_model_without_host_windows_uses_rihem_features_only(self) -> None:
        _, model, _ = self.train(["BENIGN", "DoS"], "binary", host_windows=False)
        self.assertEqual(model["feature_columns"], FEATURES)

    def test_once_model_is_trained_on_everything_without_a_test(self) -> None:
        report, model, flows = self.train(["BENIGN", "DoS"], "binary", mode="once")
        self.assertEqual(report, "")
        self.assertEqual(model["trained_until"], str(flows["orig_timestamp"].max()))
        self.assertEqual(model["model"].get_params()["n_estimators"], 50)  # Rihem's settings

    def test_multiclass_model_learns_attack_types_only(self) -> None:
        report, model, _ = self.train(["BENIGN", "DoS", "PortScan", "DoS - Attempted"], "multiclass")

        self.assertIn("PortScan", report)
        self.assertNotIn("BENIGN", report)
        self.assertNotIn("Attempted", report)  # Rihem's is_attack: attempted attacks are normal
        self.assertEqual(set(model["model"].classes_), {"DoS", "PortScan"})


if __name__ == "__main__":
    unittest.main()
