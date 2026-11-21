"""Small offline tests for Stage 2; run with pytest after copying into tests/."""

import numpy as np

from stream.stage2_anomaly_b import AnomalyBDetector
from common.schema import validate_alert


def test_stream_model_scores_unseen_hosts(tmp_path):
    model = tmp_path / "model.npz"
    np.savez_compressed(
        model,
        hosts=np.array(["OLD"]),
        expected=np.array([0.5]),
        population_expected=np.float64(0.0),
        calibration_errors=np.array([0.0, 0.0, 0.5, 1.0, 1.0, 2.0]),
        alert_threshold=np.float64(0.8),
        window_seconds=np.int64(60),
        test_start=np.int64(120),
    )
    detector = AnomalyBDetector(model)
    base = {"dataset": "lanl", "host": "NEW"}
    assert detector.process({**base, "orig_time": 120, "dst_host": "A"}) == []
    # Novel destination B starts the next window, which closes the previous one.
    assert detector.process({**base, "orig_time": 180, "dst_host": "B"}) == []
    assert detector.process({**base, "orig_time": 181, "dst_host": "C"}) == []
    alerts = detector.process({**base, "orig_time": 240, "dst_host": "D"})
    assert len(alerts) == 1
    alert = alerts[0]
    assert alert["alert_id"] == "slim-anomaly-b-NEW-180"
    assert alert["count"] == 2
    assert validate_alert(alert)[0]
    assert detector.process({**base, "is_test": True, "orig_time": 300, "dst_host": "X"}) == []
    assert ("NEW", "X") not in detector.seen_pairs


def test_early_period_only_warms_up(tmp_path):
    model = tmp_path / "model.npz"
    np.savez_compressed(
        model,
        hosts=np.array([], dtype=str), expected=np.array([]),
        population_expected=np.float64(0.0),
        calibration_errors=np.array([0.0, 1.0]),
        alert_threshold=np.float64(0.4),
        window_seconds=np.int64(60), test_start=np.int64(120),
    )
    detector = AnomalyBDetector(model)
    base = {"dataset": "lanl", "host": "X"}
    detector.process({**base, "orig_time": 60, "dst_host": "A"})
    assert detector.process({**base, "orig_time": 120, "dst_host": "A"}) == []
    assert ("X", "A") in detector.seen_pairs
    assert detector.process({**base, "orig_time": 180, "dst_host": "B"}) == []
