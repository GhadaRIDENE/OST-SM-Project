"""Tests of stage 1, host windows (Ghada)."""
import json
import unittest

import numpy as np
import pandas as pd

from common.kafka_io import decode_value, encode_value
from stream.stage1_aggregate import HostWindowAggregator


def feature_flow(second: int, src: str = "192.168.10.5", dst: str = "8.8.8.8") -> dict:
    """A network.features message as Rihem's stage 1 sends it (`second` after 08:00:00)."""
    time = pd.Timestamp("2017-07-03 08:00:00") + pd.Timedelta(seconds=second)
    return {
        "day": "monday",
        "id": second,
        "src_ip": src,
        "src_port": 50000,
        "dst_ip": dst,
        "dst_port": 53,
        "protocol": 17,
        "flow_key": f"monday-{second}",
        "features": {
            "flow_duration": 100.0,
            "syn_flag_count": 0.0,
            "rst_flag_count": 0.0,
            "total_fwd_packet": 2.0,
            "total_bwd_packets": 1.0,
            "total_length_of_fwd_packet": 120.0,
        },
        "total_length_of_bwd_packet": 80.0,
        "label": "BENIGN",
        "is_attack": 0,
        "orig_timestamp": str(time).replace(" ", "T"),
        "timestamp": "2026-11-14T15:00:00.000Z",
        "dataset": "cicids2017",
    }


class Stage1Tests(unittest.TestCase):
    def test_window_is_published_once_complete(self) -> None:
        aggregator = HostWindowAggregator(window="30s", allowed_lateness="10s")
        aggregator.add(feature_flow(1))
        aggregator.add(feature_flow(20, dst="1.1.1.1"))
        aggregator.add(feature_flow(35))
        # 08:00:35 is past the window end, but not past end + lateness
        self.assertEqual(aggregator.close_windows(aggregator.complete_until([])), [])

        aggregator.add(feature_flow(41))
        summaries = aggregator.close_windows(aggregator.complete_until([]))

        self.assertEqual(len(summaries), 1)
        summary = summaries[0]
        self.assertEqual(summary["host"], "192.168.10.5")
        self.assertEqual(summary["window_start"], "2017-07-03T08:00:00Z")
        self.assertEqual(summary["window_end"], "2017-07-03T08:00:30Z")
        self.assertEqual(summary["flow_count"], 2)
        self.assertEqual(summary["distinct_peer_ips"], 2)
        self.assertEqual(summary["total_packets"], 6)
        self.assertEqual(summary["total_bytes"], 400)  # uses Rihem's backward bytes
        json.loads(encode_value(summary))  # can be sent to Kafka

    def test_one_message_per_host(self) -> None:
        aggregator = HostWindowAggregator(window="30s", allowed_lateness="0s")
        aggregator.add(feature_flow(1))
        aggregator.add(feature_flow(2, src="192.168.10.8"))
        aggregator.add(feature_flow(31))
        summaries = aggregator.close_windows(aggregator.complete_until([]))
        self.assertEqual({s["host"] for s in summaries}, {"192.168.10.5", "192.168.10.8"})

    def test_window_waits_for_a_partition_with_unread_flows(self) -> None:
        # the real problem seen with the replay: partition 2 is far ahead of partition 1
        aggregator = HostWindowAggregator(window="30s", allowed_lateness="0s")
        aggregator.add(feature_flow(1), partition=1)
        aggregator.add(feature_flow(600, src="192.168.10.8"), partition=2)

        # partition 1 still has unread flows: the window of 08:00:00 must stay open
        self.assertEqual(aggregator.complete_until([1]), pd.Timestamp("2017-07-03 08:00:01", tz="UTC"))
        self.assertEqual(aggregator.close_windows(aggregator.complete_until([1])), [])

        aggregator.add(feature_flow(25), partition=1)  # would have been dropped before
        aggregator.add(feature_flow(40), partition=1)
        summaries = aggregator.close_windows(aggregator.complete_until([1]))

        self.assertEqual(len(summaries), 1)
        self.assertEqual(summaries[0]["flow_count"], 2)
        self.assertEqual(aggregator.dropped_flows, 0)

    def test_nothing_closes_before_every_unread_partition_was_read(self) -> None:
        aggregator = HostWindowAggregator(window="30s", allowed_lateness="0s")
        aggregator.add(feature_flow(600), partition=0)
        self.assertIsNone(aggregator.complete_until([0, 1]))

    def test_late_flow_is_dropped(self) -> None:
        aggregator = HostWindowAggregator(window="30s", allowed_lateness="0s")
        aggregator.add(feature_flow(1))
        aggregator.add(feature_flow(31))
        self.assertEqual(len(aggregator.close_windows(aggregator.complete_until([]))), 1)
        aggregator.add(feature_flow(5))
        self.assertEqual(aggregator.dropped_flows, 1)

    def test_flow_without_time_is_dropped(self) -> None:
        aggregator = HostWindowAggregator()
        aggregator.add({**feature_flow(1), "orig_timestamp": "not a time"})
        self.assertEqual(aggregator.dropped_flows, 1)
        self.assertEqual(aggregator.open_windows, {})

    def test_all_open_windows_are_published_at_the_end(self) -> None:
        aggregator = HostWindowAggregator()
        aggregator.add(feature_flow(1))
        self.assertEqual(len(aggregator.close_windows(all_windows=True)), 1)
        self.assertEqual(aggregator.open_windows, {})


class MessageTests(unittest.TestCase):
    def test_nan_and_infinity_become_null(self) -> None:
        raw = encode_value({"a": float("nan"), "b": float("inf"), "d": np.int64(3)})
        self.assertEqual(json.loads(raw), {"a": None, "b": None, "d": 3})

    def test_broken_message_decodes_to_none(self) -> None:
        self.assertIsNone(decode_value(b"not json"))


if __name__ == "__main__":
    unittest.main()
