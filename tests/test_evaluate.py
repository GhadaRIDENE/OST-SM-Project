"""Tests of the evaluation of models A and B (Ghada)."""
import unittest

import pandas as pd

from batch.evaluate import detection_delays, recall_per_attack, scores, thursday_and_friday


def prediction(model: str, key: int, second: int, label: str, predicted: int, variant: str | None = None,
               day: str = "2017-07-06") -> dict:
    """One message of network.predictions-a or -b (only the fields the evaluation uses)."""
    return {"model": model, "variant": variant, "flow_key": f"thursday-{key}", "label": label,
            "is_attack": int(label != "BENIGN"), "prediction": predicted, "latency_ms": 50,
            "orig_timestamp": f"{day}T10:00:{second:02d}"}


class EvaluationTests(unittest.TestCase):
    def predictions(self) -> pd.DataFrame:
        return pd.DataFrame([
            # flow 1: normal; A is right, B raises a false alarm
            prediction("A", 1, 0, "BENIGN", 0), prediction("B", 1, 0, "BENIGN", 1, "once"),
            # flows 2-3: a DoS starting at 10:00:05; A catches it at once, B only at 10:00:09
            prediction("A", 2, 5, "DoS", 1), prediction("B", 2, 5, "DoS", 0, "once"),
            prediction("A", 3, 9, "DoS", 1), prediction("B", 3, 9, "DoS", 1, "once"),
            prediction("A", 4, 10, "DoS", 1),                                   # B never answered flow 4
            prediction("A", 5, 0, "DoS", 1, day="2017-07-05"),                   # Wednesday: not scored
            prediction("B", 5, 0, "DoS", 1, "once", day="2017-07-05"),
        ])

    def test_only_thursday_friday_flows_answered_by_every_model_are_scored(self) -> None:
        p = thursday_and_friday(self.predictions())
        self.assertEqual(sorted(p["flow_key"].unique()), ["thursday-1", "thursday-2", "thursday-3"])
        self.assertEqual(sorted(p["model"].unique()), ["A", "B-once"])

    def test_scores_and_recall_per_attack(self) -> None:
        p = thursday_and_friday(self.predictions())
        table = scores(p)
        self.assertEqual(table.loc["A", "accuracy"], 1.0)
        self.assertEqual(table.loc["B-once", "false alarms"], 1.0)
        self.assertEqual(table.loc["B-once", "attacks caught"], 0.5)
        self.assertEqual(recall_per_attack(p).loc["DoS", "B-once"], 0.5)

    def test_detection_delay_in_dataset_time(self) -> None:
        delays = detection_delays(thursday_and_friday(self.predictions()))
        row = delays.iloc[0]
        self.assertEqual((row["A"], row["B-once"]), (0.0, 4.0))


if __name__ == "__main__":
    unittest.main()
