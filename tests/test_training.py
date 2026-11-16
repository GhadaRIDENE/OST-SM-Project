"""Tests of Batch 2, the training of model B (Ghada)."""
import tempfile
import unittest
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from batch.training import load_flows, sample_normal_flows, split_per_day_and_label, train_model
from common.prediction import predict_flow_frame
from common.windows import HOST_COLUMNS, add_previous_host_windows, aggregate_host_windows
from stream.stage1_features import load_config

FEATURES = load_config()["features"]  # Rihem's 25 features


def csv_rows(labels: list[str], rows_per_day: int = 20) -> pd.DataFrame:
    """Raw CIC-IDS2017 rows (CSV column names) over 5 days, as the daily CSVs have them."""
    source_columns = [c for c in load_config()["source_columns"] if c != "is_well_known_port"]
    rows = []
    for day in range(5):
        for number in range(rows_per_day):
            label = labels[number % len(labels)]
            attack = label != "BENIGN" and not label.endswith(" - Attempted")
            row = {column: float(number % 7) for column in source_columns}
            row.update({
                "id": number,
                "Src IP": "10.0.0.66" if attack else "192.168.10.5",
                "Src Port": 50000 + number,
                "Dst IP": f"192.168.10.{number % 5}",
                "Dst Port": 80 if attack else 443,
                "Protocol": 6,
                "Timestamp": f"2017-07-{3 + day:02d} 10:00:{number * 2:02d}",
                "SYN Flag Count": 1.0 if attack else 0.0,
                "Total Length of Bwd Packet": 50.0,
                "Bwd Header Length": 20.0,
                "Label": label,
            })
            rows.append(row)
    return pd.DataFrame(rows)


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
        with tempfile.TemporaryDirectory() as folder:
            frame = csv_rows(labels)
            first, second = Path(folder) / "first.csv", Path(folder) / "second.csv"
            frame[frame["Timestamp"] < "2017-07-06"].to_csv(first, index=False)
            frame[frame["Timestamp"] >= "2017-07-06"].to_csv(second, index=False)
            model_path = Path(folder) / "model.joblib"

            report = train_model([first, second], model_path, task, mode, host_windows)
            model = joblib.load(model_path)
            flows = load_flows([first, second])
        return report, model, flows

    def test_load_flows_uses_rihem_cleaning(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            frame = csv_rows(["BENIGN", "DoS"])
            frame.loc[0, "Protocol"] = 0               # broken flow: dropped
            frame.loc[1, "Flow Bytes/s"] = np.inf       # Infinity -> 0
            path = Path(folder) / "day.csv"
            frame.to_csv(path, index=False)

            flows = load_flows([path])

        self.assertEqual(len(flows), len(frame) - 1)
        self.assertEqual(flows.loc[0, "flow_bytes_s"], 0)
        self.assertIn("orig_timestamp", flows.columns)
        self.assertEqual(sorted(flows["is_attack"].unique()), [0, 1])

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
