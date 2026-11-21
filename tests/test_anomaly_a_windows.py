"""Run from the project folder:  python -m unittest tests.test_anomaly_a_windows tests.test_anomaly_a_scorer tests.test_anomaly_a_alerting tests.test_anomaly_a_ewma"""
import os
import sys
import unittest

from stream.host_windows import Windower  # noqa: E402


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

    def test_model_features_of_source_records(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A", "X"))
        w.add(ev(101, "A", "X"))
        w.add(ev(102, "A", "Y"))
        w.add(ev(110, "A", "X"))   # window 110: nothing new; window 100 closes
        w.add(ev(140, "A", "Z"))   # window 110 closes
        recs = {(r["window_start"], r["host"], r["role"]): r for r in w.pop_finished()}
        first, second = recs[(100, "A", "src")], recs[(110, "A", "src")]
        self.assertEqual((first["distinct_dst"], first["new_dst"], first["windows_seen"]), (2, 2, 0))
        self.assertEqual(first["windows_since_last"], 1)    # first window the stream saw: 100 - 10 = 90
        self.assertEqual((second["distinct_dst"], second["new_dst"], second["windows_seen"]), (1, 0, 1))
        self.assertEqual(second["windows_since_last"], 1)

    def test_windows_since_last_counts_the_gap(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A", "X"))
        w.add(ev(150, "A", "X"))   # window 150: previous active window was 100
        w.add(ev(200, "A", "X"))
        recs = {(r["window_start"], r["host"], r["role"]): r for r in w.pop_finished()}
        self.assertEqual(recs[(150, "A", "src")]["windows_since_last"], 5)

    def test_no_model_features_on_destination_or_zero_records(self):
        w = Windower(10, 1)   # busy after 1 event, so A gets zero counts
        w.add(ev(100, "A", "B"))
        w.add(ev(130, "C", "B"))
        recs = {(r["window_start"], r["host"], r["role"]): r for r in w.pop_finished()}
        self.assertNotIn("new_dst", recs[(100, "B", "dst")])
        self.assertEqual(recs[(110, "A", "src")]["count"], 0)
        self.assertNotIn("new_dst", recs[(110, "A", "src")])

    def test_snapshot_does_not_move_host_memory_forward(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A", "X"))
        w.snapshot_open()
        w.add(ev(110, "A", "X"))
        recs = {(r["window_start"], r["host"], r["role"]): r for r in w.pop_finished()}
        self.assertEqual(recs[(100, "A", "src")]["new_dst"], 1)   # still new: the snapshot kept no memory
        self.assertEqual(recs[(100, "A", "src")]["windows_seen"], 0)

    def test_partitions_read_at_different_speeds_lose_nothing(self):
        # Partition 0 is read to the end before partition 1 delivers anything (re-reading a topic).
        events = [(0, ev(100 + 10 * i, "A", "X")) for i in range(5)] + \
                 [(1, ev(100 + 10 * i, "B", "X")) for i in range(5)]
        w = Windower(10, 1000, partitions=2)
        out = []
        for part, e in events:
            w.add(e, part)
            out += w.pop_finished()
        out += w.snapshot_open()
        self.assertEqual(w.late, 0)
        got = as_dict(out)
        self.assertEqual([got[(100 + 10 * i, "A", "src")] for i in range(5)], [1] * 5)
        self.assertEqual([got[(100 + 10 * i, "B", "src")] for i in range(5)], [1] * 5)

    def test_nothing_closes_until_every_partition_has_data(self):
        w = Windower(10, 1000, partitions=3)
        for t in (100, 110, 120):
            w.add(ev(t, "A"), 0)
        w.add(ev(125, "B"), 1)
        self.assertEqual(w.pop_finished(), [])   # partition 2 has not delivered anything yet
        w.add(ev(115, "C"), 2)                   # slowest partition is now at window 110
        self.assertEqual({r["window_start"] for r in w.pop_finished()}, {100})

    def test_single_partition_closes_like_before(self):
        w = Windower(10, 1000)
        w.add(ev(100, "A"))
        w.add(ev(110, "A"))
        self.assertEqual({r["window_start"] for r in w.pop_finished()}, {100})


def uev(t, host, dst, user, ok="Success"):
    return {"orig_time": t, "host": host, "dst_host": dst, "user": user, "success": ok}


def src_recs(w):
    return {(r["window_start"], r["host"]): r for r in w.pop_finished() if r["role"] == "src"}


class UserFeaturesTest(unittest.TestCase):
    def test_users_failures_and_new_user_dst_pairs(self):
        w = Windower(10, 1000)
        w.add(uev(100, "A", "X", "u1"))
        w.add(uev(101, "A", "X", "u2", ok="Fail"))
        w.add(uev(102, "A", "Y", "u1"))
        w.add(uev(110, "A", "X", "u1"))    # window 110: the pair (u1, X) was used before
        w.add(uev(120, "A", "X", "u3"))
        got = src_recs(w)
        first, second = got[(100, "A")], got[(110, "A")]
        self.assertEqual((first["distinct_user"], first["failures"], first["new_user_dst"]), (2, 1, 3))
        self.assertEqual((second["distinct_user"], second["failures"], second["new_user_dst"]), (1, 0, 0))

    def test_pair_new_for_every_host_that_uses_it_in_its_first_window(self):
        w = Windower(10, 1000)
        w.add(uev(100, "A", "X", "u1"))
        w.add(uev(100, "B", "X", "u1"))     # same pair, same window: new for both
        w.add(uev(110, "B", "X", "u1"))     # a window later: known
        w.add(uev(120, "A", "X", "u9"))
        got = src_recs(w)
        self.assertEqual((got[(100, "A")]["new_user_dst"], got[(100, "B")]["new_user_dst"]), (1, 1))
        self.assertEqual(got[(110, "B")]["new_user_dst"], 0)

    def test_difference_from_the_hosts_own_average(self):
        import math
        w = Windower(10, 1000)
        for t in (100, 110):                 # two ordinary windows with 1 event each
            w.add(uev(t, "A", "X", "u1"))
        for i in range(8):                   # a window with 8 events
            w.add(uev(120, "A", "X", "u1"))
        w.add(uev(130, "A", "X", "u1"))
        got = src_recs(w)
        self.assertEqual(got[(100, "A")]["d_count"], 0.0)                       # first window: nothing before it
        self.assertAlmostEqual(got[(110, "A")]["d_count"], 0.0, places=5)       # same as its past
        self.assertAlmostEqual(got[(120, "A")]["d_count"], math.log1p(8) - math.log1p(1), places=5)

    def test_snapshot_leaves_averages_and_pairs_alone(self):
        w = Windower(10, 1000)
        w.add(uev(100, "A", "X", "u1"))
        w.snapshot_open()
        w.add(uev(110, "A", "X", "u1"))
        got = src_recs(w)
        self.assertEqual(got[(100, "A")]["new_user_dst"], 1)
        self.assertEqual(got[(100, "A")]["d_count"], 0.0)


if __name__ == "__main__":
    unittest.main()
