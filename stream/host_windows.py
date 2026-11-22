"""Tumbling-window counting for stage 1, with no Kafka or Elasticsearch in it.

Each event is counted twice: for its source computer (role "src", how much a
machine initiates) and for its destination computer (role "dst", how much a
machine is logged into).

Records with role "src" and a non-zero count also carry the features of the batch model
(computed exactly like batch/anomaly_a_series.py and batch/anomaly_a_train.py):
  distinct_dst        different computers the host logged into in this window
  new_dst             of those, how many it had never contacted in an earlier window
  distinct_user       different user accounts in the host's events in this window
  new_user_dst        (user, destination) pairs the host used that no host had used in an earlier window
  failures            events whose result is not "Success"
  windows_since_last  windows since the host's previous active window (for its first window: since
                      the window before the first one this stream saw)
  windows_seen        active windows of the host before this one
  d_<count>           for each of the six counts (count, distinct_dst, new_dst, distinct_user,
                      new_user_dst, failures): log1p(value) minus the host's own average of log1p(value)
                      over its earlier active windows (0 for its first window): "unusual for THIS host"
Per host the stream keeps every destination it has contacted, and one set of all (user, destination)
pairs, so memory grows with the number of distinct pairs.
"""
import math
from collections import defaultdict

COUNTS = ["count", "distinct_dst", "new_dst", "distinct_user", "new_user_dst", "failures"]


class Windower:
    def __init__(self, window_s, min_events_for_zeros, partitions=1):
        self.window_s = window_s
        self.partitions = partitions     # a window closes only when all partitions are past it
        self.part_max = {}               # partition -> newest window seen in it
        self.min_events = min_events_for_zeros
        self.open = {}                   # window_start -> {(host, role): count}
        self.open_dsts = {}              # window_start -> {host: set of destinations}
        self.open_users = {}             # window_start -> {host: set of users}
        self.open_pairs = {}             # window_start -> {host: set of (user, destination)}
        self.open_fail = {}              # window_start -> {host: events that were not a success}
        self.totals = defaultdict(int)   # (host, role) -> events in closed windows
        self.tracked = set()             # busy (host, role) pairs that get zero counts
        self.known_dsts = defaultdict(set)  # host -> destinations contacted in closed windows
        self.known_pairs = set()         # (user, destination) pairs used in closed windows
        self.last_win = {}               # host -> start of its previous active window
        self.seen = defaultdict(int)     # host -> active windows so far (closed ones)
        self.sums = {}                   # host -> sum over its closed active windows of log1p of the 6 counts
        self.first_win = None            # first window this stream saw
        self.next_flush = None           # first window that is not closed yet
        self.late = 0                    # events dropped because their window was closed

    @property
    def watermark(self):
        """Oldest of the partitions' newest windows: everything before it is complete.

        Partitions are read at different speeds (e.g. when re-reading a topic from the start), so one
        partition must not close windows that another has not delivered yet. None until every
        partition has delivered at least one event.
        """
        if len(self.part_max) < self.partitions:
            return None
        return min(self.part_max.values())

    def add(self, ev, partition=0):
        win = int(ev["orig_time"]) // self.window_s * self.window_s  # dataset time, in seconds
        if self.next_flush is None:
            self.next_flush = self.first_win = win
        if win < self.next_flush:
            self.late += 1
            return
        host = ev["host"]
        counts = self.open.setdefault(win, defaultdict(int))
        counts[(host, "src")] += 1
        user = ev.get("user")
        if user:
            self.open_users.setdefault(win, defaultdict(set))[host].add(user)
        if ev.get("success", "Success") != "Success":
            self.open_fail.setdefault(win, defaultdict(int))[host] += 1
        if ev.get("dst_host"):
            counts[(ev["dst_host"], "dst")] += 1
            self.open_dsts.setdefault(win, defaultdict(set))[host].add(ev["dst_host"])
            if user:
                self.open_pairs.setdefault(win, defaultdict(set))[host].add((user, ev["dst_host"]))
        self.part_max[partition] = max(self.part_max.get(partition, win), win)

    def _src_features(self, w, h, c, final):
        d = self.open_dsts.get(w, {}).get(h, set())
        prev = self.last_win.get(h, self.first_win - self.window_s)
        pairs = self.open_pairs.get(w, {}).get(h, set())
        users = self.open_users.get(w, {}).get(h, set())
        rec = {
            "distinct_dst": len(d),
            "new_dst": len(d - self.known_dsts.get(h, set())),
            "distinct_user": len(users),
            "new_user_dst": sum(1 for p in pairs if p not in self.known_pairs),
            "failures": self.open_fail.get(w, {}).get(h, 0),
            "windows_since_last": (w - prev) // self.window_s,
            "windows_seen": self.seen.get(h, 0),
        }
        logs = [math.log1p(v) for v in (c, rec["distinct_dst"], rec["new_dst"], rec["distinct_user"],
                                        rec["new_user_dst"], rec["failures"])]
        n, sums = self.seen.get(h, 0), self.sums.get(h)
        for name, v, i in zip(COUNTS, logs, range(len(logs))):
            rec["d_" + name] = round(v - sums[i] / n, 6) if n > 0 else 0.0
        if final:
            self.known_dsts[h] |= d
            self.last_win[h] = w
            self.seen[h] += 1
            acc = self.sums.setdefault(h, [0.0] * len(logs))
            for i, v in enumerate(logs):
                acc[i] += v
        return rec, pairs

    def _records(self, w, counts, final):
        """Non-zero counts of window w, plus zeros for busy hosts that were quiet in it.

        A closed window (final) also moves each source host's memory (destinations, last window,
        windows seen, averages) forward; a snapshot of an open window leaves it untouched.
        """
        recs = [(h, r, c) for (h, r), c in counts.items()]
        recs += [(h, r, 0) for (h, r) in self.tracked if (h, r) not in counts]
        out, new_pairs = [], set()
        for h, r, c in recs:
            rec = {"window_start": w, "host": h, "role": r, "count": c, "final": final}
            if r == "src" and c > 0:
                feats, pairs = self._src_features(w, h, c, final)
                rec.update(feats)
                new_pairs |= pairs
            out.append(rec)
        if final:   # pairs become "known" only after the whole window, so every host of the window sees them as new
            self.known_pairs |= new_pairs
        return out

    def pop_finished(self):
        """Close every window before the watermark, including windows with no events at all."""
        out = []
        if self.watermark is None:
            return out
        while self.next_flush < self.watermark:
            w = self.next_flush
            counts = self.open.pop(w, {})
            out.extend(self._records(w, counts, final=True))
            for store in (self.open_dsts, self.open_users, self.open_pairs, self.open_fail):
                store.pop(w, None)
            for key, c in counts.items():
                self.totals[key] += c
                if self.totals[key] >= self.min_events:
                    self.tracked.add(key)
            self.next_flush += self.window_s
        return out

    def snapshot_open(self):
        """Current counts of the still-open window(s). Not final: later events may add to them."""
        out = []
        for w in sorted(self.open):
            out.extend(self._records(w, self.open[w], final=False))
        return out
