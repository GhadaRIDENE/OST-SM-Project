"""Tests of the hourly retraining (Ghada)."""
import unittest

import pandas as pd

from batch.retrain_hourly import complete_until, flows_from_documents


class HourlyRetrainingTests(unittest.TestCase):
    def test_an_hour_is_complete_once_flows_one_minute_later_are_stored(self) -> None:
        self.assertEqual(complete_until(pd.Timestamp("2017-07-06 11:00:30", tz="UTC")),
                         pd.Timestamp("2017-07-06 10:00", tz="UTC"))
        self.assertEqual(complete_until(pd.Timestamp("2017-07-06 11:01:00", tz="UTC")),
                         pd.Timestamp("2017-07-06 11:00", tz="UTC"))

    def test_stored_flows_get_the_features_as_columns(self) -> None:
        document = {"flow_key": "thursday-1", "src_ip": "192.168.10.5", "orig_timestamp": "2017-07-06T10:00:00",
                    "is_attack": 0, "features": {"flow_duration": 100.0}, "total_length_of_bwd_packet": 80.0}
        flows = flows_from_documents([document])
        self.assertEqual(flows.loc[0, "flow_duration"], 100.0)
        self.assertEqual(flows.loc[0, "total_length_of_bwd_packet"], 80.0)
        self.assertNotIn("features", flows.columns)
        self.assertEqual(str(flows["orig_timestamp"].dt.tz), "UTC")


if __name__ == "__main__":
    unittest.main()
