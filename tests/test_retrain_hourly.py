"""Tests of the hourly retraining (Ghada)."""
import unittest

import pandas as pd

from batch.retrain_hourly import complete_until


class HourlyRetrainingTests(unittest.TestCase):
    def test_an_hour_is_complete_once_flows_one_minute_later_are_stored(self) -> None:
        self.assertEqual(complete_until(pd.Timestamp("2017-07-06 11:00:30", tz="UTC")),
                         pd.Timestamp("2017-07-06 10:00", tz="UTC"))
        self.assertEqual(complete_until(pd.Timestamp("2017-07-06 11:01:00", tz="UTC")),
                         pd.Timestamp("2017-07-06 11:00", tz="UTC"))


if __name__ == "__main__":
    unittest.main()
