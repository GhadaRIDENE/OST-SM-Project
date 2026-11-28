"""Online anomaly scoring of event rates, with no Kafka in it.

For every (host, role) we keep a running average and variance of the per-window count
(exponentially weighted, so the baseline follows slow changes). A new count is scored
against the baseline *before* it updates it:

    z     = (count - mean) / std            std never drops below sqrt(mean) (Poisson-like noise) or 1
    score = 1 - exp(-z^2 / 50)              0 = normal, about 0.4 at z=5, 0.7 at z=8, 1 = extreme

Both spikes and drops score high. Counts that are far from the baseline update it only
up to 4 std, so one burst does not become the new normal. The first `warmup` windows of
a host only build the baseline and get no score.
"""
import math


class RateDetector:
    def __init__(self, alpha=0.05, warmup=30):
        self.alpha = alpha
        self.warmup = warmup
        self.state = {}  # (host, role) -> [n, mean, var]

    def score(self, host, role, count):
        """Return None during warm-up, else {"expected", "z", "score"}. Updates the baseline."""
        st = self.state.get((host, role))
        if st is None:
            self.state[(host, role)] = [1, float(count), 0.0]
            return None
        n, mean, var = st
        std = math.sqrt(max(var, mean, 1.0))
        z = (count - mean) / std
        out = None
        if n >= self.warmup:
            out = {"expected": round(mean, 2), "z": round(z, 2), "score": round(1 - math.exp(-z * z / 50), 4)}
        clipped = mean + max(-4.0, min(4.0, z)) * std
        diff = clipped - mean
        st[1] = mean + self.alpha * diff
        st[2] = (1 - self.alpha) * (var + self.alpha * diff * diff)
        st[0] = n + 1
        return out
