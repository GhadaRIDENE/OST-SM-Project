import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stream"))
from detector import RateDetector  # noqa: E402


def warmed(det, counts, host="h", role="src"):
    out = None
    for c in counts:
        out = det.score(host, role, c)
    return out


class DetectorTests(unittest.TestCase):
    def test_no_score_during_warmup(self):
        det = RateDetector(warmup=5)
        self.assertTrue(all(det.score("h", "src", 10) is None for _ in range(5)))
        self.assertIsNotNone(det.score("h", "src", 10))

    def test_normal_value_scores_low(self):
        det = RateDetector(warmup=5)
        res = warmed(det, [100, 98, 103, 101, 99, 100, 102, 100])
        self.assertLess(res["score"], 0.1)

    def test_spike_scores_high(self):
        det = RateDetector(warmup=5)
        warmed(det, [100, 98, 103, 101, 99, 100, 102])
        self.assertGreater(det.score("h", "src", 400)["score"], 0.9)

    def test_drop_to_zero_scores_high(self):
        det = RateDetector(warmup=5)
        warmed(det, [100, 98, 103, 101, 99, 100, 102])
        self.assertGreater(det.score("h", "src", 0)["score"], 0.8)

    def test_low_rate_host_is_not_oversensitive(self):
        det = RateDetector(warmup=5)
        warmed(det, [1, 0, 2, 1, 1, 0, 1, 2])
        self.assertLess(det.score("h", "src", 4)["score"], 0.5)

    def test_one_burst_does_not_become_normal(self):
        det = RateDetector(warmup=5)
        warmed(det, [100, 98, 103, 101, 99, 100, 102])
        det.score("h", "src", 5000)
        self.assertGreater(det.score("h", "src", 400)["score"], 0.9)

    def test_hosts_and_roles_are_independent(self):
        det = RateDetector(warmup=2)
        warmed(det, [10, 10, 10, 10], host="a", role="src")
        self.assertIsNone(det.score("a", "dst", 500))


if __name__ == "__main__":
    unittest.main()
