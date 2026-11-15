
import unittest

from stream.stage_host_normalization import normalize_lanl_event


class TestHostNormalization(unittest.TestCase):

    def setUp(self):
        self.event = {
            "dataset": "lanl",
            "host": " C123 ",
            "timestamp": "2026-11-15T17:00:00+01:00",
            "orig_timestamp": "1970-01-02T14:53:20Z",
            "orig_time": 140000,
        }

    def test_valid_event(self):
        result = normalize_lanl_event(self.event)

        self.assertEqual(result["host"], "C123")
        self.assertEqual(
            result["timestamp"],
            "2026-11-15T16:00:00Z"
        )
        self.assertEqual(
            result["orig_timestamp"],
            self.event["orig_timestamp"]
        )
        self.assertEqual(result["orig_time"], 140000)
        self.assertEqual(self.event["host"], " C123 ")

    def test_missing_host(self):
        with self.assertRaises(ValueError):
            normalize_lanl_event({**self.event, "host": ""})

    def test_invalid_timestamp(self):
        with self.assertRaises(ValueError):
            normalize_lanl_event(
                {**self.event, "timestamp": "invalid"}
            )
