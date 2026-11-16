"""Tests of the Elasticsearch sink (Ghada)."""
import unittest

from stream.sink_elasticsearch import document_id


class SinkTests(unittest.TestCase):
    def test_a_flow_is_stored_under_its_flow_key(self) -> None:
        self.assertEqual(document_id({"flow_key": "monday-45"}), "monday-45")

    def test_predictions_of_a_and_b_get_different_ids(self) -> None:
        model_a = {"model": "A", "flow_key": "monday-45"}
        model_b = {"model": "B", "variant": "once", "flow_key": "monday-45"}
        self.assertEqual(document_id(model_a), "A-monday-45")
        self.assertEqual(document_id(model_b), "B-once-monday-45")


if __name__ == "__main__":
    unittest.main()
