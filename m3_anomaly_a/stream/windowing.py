"""Tumbling-window counting for stage 1, with no Kafka or Elasticsearch in it.

Each event is counted twice: for its source computer (role "src", how much a
machine initiates) and for its destination computer (role "dst", how much a
machine is logged into).
"""
from collections import defaultdict


class Windower:
    def __init__(self, window_s, min_events_for_zeros):
        self.window_s = window_s
        self.min_events = min_events_for_zeros
        self.open = {}                   # window_start -> {(host, role): count}
        self.totals = defaultdict(int)   # (host, role) -> events in closed windows
        self.tracked = set()             # busy (host, role) pairs that get zero counts
        self.next_flush = None           # first window that is not closed yet
        self.watermark = None            # newest window seen
        self.late = 0                    # events dropped because their window was closed

    def add(self, ev):
        win = int(ev["orig_time"]) // self.window_s * self.window_s  # dataset time, in seconds
        if self.next_flush is None:
            self.next_flush = win
        if win < self.next_flush:
            self.late += 1
            return
        counts = self.open.setdefault(win, defaultdict(int))
        counts[(ev["host"], "src")] += 1
        if ev.get("dst_host"):
            counts[(ev["dst_host"], "dst")] += 1
        if self.watermark is None or win > self.watermark:
            self.watermark = win

    def _records(self, w, counts, final):
        """Non-zero counts of window w, plus zeros for busy hosts that were quiet in it."""
        recs = [(h, r, c) for (h, r), c in counts.items()]
        recs += [(h, r, 0) for (h, r) in self.tracked if (h, r) not in counts]
        return [{"window_start": w, "host": h, "role": r, "count": c, "final": final}
                for h, r, c in recs]

    def pop_finished(self):
        """Close every window before the watermark, including windows with no events at all."""
        out = []
        if self.watermark is None:
            return out
        while self.next_flush < self.watermark:
            w = self.next_flush
            counts = self.open.pop(w, {})
            out.extend(self._records(w, counts, final=True))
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
