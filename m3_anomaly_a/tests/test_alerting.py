import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stream"))
from alerting import HostDayAlerter  # noqa: E402

H = 3600


class HostDayAlerterTest(unittest.TestCase):
    def test_one_unusual_hour_is_not_enough(self):
        a = HostDayAlerter(2)
        self.assertIsNone(a.add("A", 10 * H, 0.999))
        self.assertIsNone(a.add("A", 10 * H + 600, 0.999))      # same hour again

    def test_second_hour_of_the_same_day_raises_one_alert(self):
        a = HostDayAlerter(2)
        a.add("A", 10 * H, 0.997)
        res = a.add("A", 12 * H, 0.999)
        self.assertEqual(res, {"hours": 2, "score": 0.999})
        self.assertIsNone(a.add("A", 15 * H, 0.9999))            # no second alert for that day

    def test_a_new_day_starts_again(self):
        a = HostDayAlerter(2)
        a.add("A", 10 * H, 0.99)
        a.add("A", 11 * H, 0.99)
        self.assertIsNone(a.add("A", 24 * H + 5 * H, 0.99))      # first unusual hour of day 2
        self.assertIsNotNone(a.add("A", 24 * H + 6 * H, 0.99))

    def test_hosts_are_counted_separately(self):
        a = HostDayAlerter(2)
        a.add("A", 10 * H, 0.99)
        self.assertIsNone(a.add("B", 11 * H, 0.99))

    def test_score_is_the_best_of_the_day(self):
        a = HostDayAlerter(2)
        a.add("A", 1 * H, 0.9999)
        self.assertEqual(a.add("A", 2 * H, 0.997)["score"], 0.9999)

    def test_min_hours_can_be_changed(self):
        a = HostDayAlerter(3)
        a.add("A", 1 * H, 0.99)
        self.assertIsNone(a.add("A", 2 * H, 0.99))
        self.assertIsNotNone(a.add("A", 3 * H, 0.99))


if __name__ == "__main__":
    unittest.main()
