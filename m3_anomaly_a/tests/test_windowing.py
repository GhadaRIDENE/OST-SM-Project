"""Run from m3_anomaly_a/:  python -m unittest discover tests"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stream"))
from windowing import Windower  # noqa: E402


def ev(t, host, dst=None):
    return {"orig_time": t, "host": host, "dst_host": dst}


def as_dict(recs):
    return {(r["window_start"], r["host"], r["role"]): r["count"] for r in recs}


class WindowerTest(unittest.TestCase):
    def test_counts_source_and_destination(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A", "B"))
        w.add(ev(103, "A", "A"))  # same computer on both sides counts once per role
        w.add(ev(110, "A", "B"))  # moves the watermark, closes window 100
        got = as_dict(w.pop_finished())
        self.assertEqual(got, {(100, "A", "src"): 2, (100, "B", "dst"): 1, (100, "A", "dst"): 1})

    def test_open_window_is_not_emitted(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A", "B"))
        self.assertEqual(w.pop_finished(), [])
        self.assertEqual(as_dict(w.snapshot_open()), {(100, "A", "src"): 1, (100, "B", "dst"): 1})

    def test_event_without_destination(self):
        w = Windower(10, 1000)
        w.add({"orig_time": 100, "host": "A"})
        w.add(ev(110, "A"))
        self.assertEqual(as_dict(w.pop_finished()), {(100, "A", "src"): 1})

    def test_zero_counts_for_busy_hosts_only(self):
        w = Windower(10, 3)  # a host is busy after 3 events
        for t in (100, 101, 102):
            w.add(ev(t, "BUSY"))
        w.add(ev(103, "RARE"))
        w.add(ev(110, "RARE"))  # window 100 closes: BUSY has 3 events -> tracked
        w.pop_finished()
        w.add(ev(120, "RARE"))  # window 110 closes: only RARE had events
        got = as_dict(w.pop_finished())
        self.assertEqual(got[(110, "BUSY", "src")], 0)
        self.assertEqual(got[(110, "RARE", "src")], 1)
        self.assertNotIn((110, "RARE", "dst"), got)

    def test_windows_without_any_events_are_emitted(self):
        w = Windower(10, 1)
        w.add(ev(100, "A"))
        w.add(ev(140, "A"))  # windows 110, 120, 130 have no events at all
        got = as_dict(w.pop_finished())
        self.assertEqual([got[(t, "A", "src")] for t in (110, 120, 130)], [0, 0, 0])

    def test_late_event_is_dropped_and_counted(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A"))
        w.add(ev(120, "A"))
        w.pop_finished()
        w.add(ev(105, "A"))  # window 100 is already closed
        self.assertEqual(w.late, 1)

    def test_snapshot_then_final_count(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A"))
        snap = w.snapshot_open()
        w.add(ev(101, "A"))  # more events arrive after the idle snapshot
        w.add(ev(110, "A"))
        final = w.pop_finished()
        self.assertEqual(as_dict(snap)[(100, "A", "src")], 1)
        self.assertEqual(as_dict(final)[(100, "A", "src")], 2)

    def test_final_flag(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A"))
        self.assertFalse(any(r["final"] for r in w.snapshot_open()))
        w.add(ev(110, "A"))
        self.assertTrue(all(r["final"] for r in w.pop_finished()))


if __name__ == "__main__":
    unittest.main()
