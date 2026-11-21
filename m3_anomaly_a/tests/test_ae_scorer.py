import os
import sys
import unittest

import numpy as np
from sklearn.neural_network import MLPRegressor
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "stream"))
from ae_scorer import FEATURES, AutoencoderScorer, EwmaScorer, feature_row  # noqa: E402
from windowing import COUNTS  # noqa: E402


def rec(count=5, dst=2, new=0, since=1, seen=50, role="src", users=1, new_pairs=0, fails=0, d=0.0, **extra):
    r = {"role": role, "host": "A", "count": count, "final": True, "window_start": 100}
    if role == "src" and count > 0:
        r.update(distinct_dst=dst, new_dst=new, windows_since_last=since, windows_seen=seen,
                 distinct_user=users, new_user_dst=new_pairs, failures=fails)
        r.update({"d_" + c: d for c in COUNTS})
    r.update(extra)
    return r


def bundle():
    """Two tiny autoencoders trained on 'ordinary' windows: a few events, seen often, close to the host's average."""
    rng = np.random.default_rng(0)
    rows = [rec(count=int(c), dst=int(ds), new=0, since=int(si), seen=int(se), d=float(dd))
            for c, ds, si, se, dd in zip(rng.integers(1, 8, 3000), rng.integers(1, 4, 3000),
                                         rng.integers(1, 3, 3000), rng.integers(30, 80, 3000),
                                         rng.normal(0, 0.1, 3000))]
    raw = np.array([feature_row(r) for r in rows])
    members = []
    for seed in (0, 1):
        scaler = StandardScaler().fit(raw)
        x = scaler.transform(raw)
        members.append({"model": MLPRegressor(hidden_layer_sizes=(8, 3, 8), max_iter=200, random_state=seed).fit(x, x),
                        "scaler": scaler})
    helper = AutoencoderScorer.__new__(AutoencoderScorer)
    helper.members = members
    err = helper.errors(raw)
    probs = np.unique(np.concatenate([np.linspace(0, 0.99, 100), 1 - np.logspace(-2, -4, 20), [1.0]]))
    return {"autoencoder": {"features": FEATURES, "members": members, "quantile_errors": np.quantile(err, probs),
                            "quantile_probs": probs, "alert_score": 0.999}}


class AutoencoderScorerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scorer = AutoencoderScorer(bundle())

    def test_scores_are_between_zero_and_one(self):
        res = self.scorer.score_many([rec(), rec(count=500, dst=300, new=250, since=900, seen=0, d=5.0)])
        self.assertTrue(all(0 <= r["score"] <= 1 for r in res))

    def test_odd_window_scores_higher_than_ordinary_one(self):
        ordinary, odd = self.scorer.score_many(
            [rec(), rec(count=1, dst=1, new=1, since=2000, seen=0, new_pairs=1, d=3.0)])
        self.assertGreater(odd["score"], ordinary["score"])
        self.assertGreater(odd["error"], ordinary["error"])

    def test_unusual_for_this_host_scores_higher(self):
        normal, jump = self.scorer.score_many([rec(count=3), rec(count=3, d=4.0)])
        self.assertGreater(jump["error"], normal["error"])

    def test_only_source_records_with_features_are_scored(self):
        res = self.scorer.score_many([rec(role="dst"), rec(count=0),
                                      {"role": "src", "count": 3, "final": True}, rec()])
        self.assertEqual([r is None for r in res], [True, True, True, False])

    def test_same_row_gives_same_score_in_any_batch(self):
        alone = self.scorer.score_many([rec()])[0]
        mixed = self.scorer.score_many([rec(count=40), rec(), rec(role="dst")])[1]
        self.assertEqual(alone, mixed)

    def test_default_alert_score_comes_from_the_model(self):
        self.assertEqual(self.scorer.default_alert_score, 0.999)

    def test_model_with_other_features_is_refused(self):
        b = bundle()
        b["autoencoder"]["features"] = FEATURES[:-1]
        with self.assertRaises(ValueError):
            AutoencoderScorer(b)


class EwmaScorerTest(unittest.TestCase):
    def test_no_score_in_warmup_then_score(self):
        s = EwmaScorer(warmup=3)
        out = [s.score_many([rec(count=10)])[0] for _ in range(5)]
        self.assertTrue(all(o is None for o in out[:3]))
        self.assertIsNotNone(out[4])


if __name__ == "__main__":
    unittest.main()
