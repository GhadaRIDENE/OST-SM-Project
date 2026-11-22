"""Tests for Batch 2 (Rihem), on small made-up flows: no Elasticsearch, no CSVs.
Run: python -m pytest tests/test_batch2_attack_types.py"""
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from batch import batch2_attack_types as b2
from stream.stage1_features import load_config

FEATURES = load_config()["features"]


def made_up_flows(per_type: int = 200) -> pd.DataFrame:
    """Three attack types on two days, easy to tell apart (each type has its own flow_duration).
    200 flows per type: the forest's settings (each tree sees 20% of the flows, at least 5 per
    leaf) need a few hundred flows to learn anything."""
    rng = np.random.default_rng(0)
    duration = {"FTP-Patator": 100.0, "SSH-Patator": 200.0, "DoS Hulk": 300.0}
    rows = []
    for day, types in [("2017-07-04", ["FTP-Patator", "SSH-Patator"]), ("2017-07-05", ["DoS Hulk"])]:
        start = pd.Timestamp(f"{day} 09:00", tz="UTC")
        for number, label in enumerate(types):
            for i in range(per_type):
                row = dict(zip(FEATURES, rng.random(len(FEATURES))))
                row["flow_duration"] = duration[label]
                row.update(label=label, is_attack=1,
                           orig_timestamp=start + pd.Timedelta(minutes=i, seconds=number))
                rows.append(row)
    return pd.DataFrame(rows).sort_values("orig_timestamp", kind="stable", ignore_index=True)


def test_split_keeps_the_first_70_percent_of_each_day_and_type():
    flows = made_up_flows(per_type=10)
    is_train = b2.split_per_day_and_label(flows)
    for label, group in flows.groupby("label"):
        train, test = group[is_train[group.index]], group[~is_train[group.index]]
        assert (len(train), len(test)) == (7, 3), label
        assert train["orig_timestamp"].max() < test["orig_timestamp"].min(), label   # test comes after train


@pytest.mark.parametrize("kind", b2.MODELS)
def test_train_learns_every_type_and_names_them(kind):
    flows = made_up_flows()
    saved = b2.train(flows, kind, cores=2)
    assert saved["kind"] == kind
    assert saved["types"] == ["DoS Hulk", "FTP-Patator", "SSH-Patator"]
    assert saved["features"] == FEATURES
    assert saved["trained_on_flows"] == len(flows)
    assert saved["model"].get_params()["class_weight"].startswith("balanced")   # notebook rihem_05
    assert (b2.predict_types(saved, flows) == flows["label"]).mean() > 0.9


def test_extra_trees_is_the_default_model():
    assert type(b2.make_model()).__name__ == "ExtraTreesClassifier"
    assert type(b2.make_model("forest")).__name__ == "RandomForestClassifier"
    assert type(b2.make_model("boosting")).__name__ == "HistGradientBoostingClassifier"
    with pytest.raises(ValueError):
        b2.make_model("svm")


@pytest.mark.parametrize("kind", b2.MODELS)
def test_evaluate_scores_every_type_on_the_last_30_percent(kind):
    flows = made_up_flows()
    result = b2.evaluate(flows, kind)
    assert result["train flows"] + result["test flows"] == len(flows)
    assert list(result["per_type"].index) == ["FTP-Patator", "SSH-Patator", "DoS Hulk"]   # time order
    assert result["per_type"]["test flows"].sum() == result["test flows"]
    assert result["confusion"].to_numpy().sum() == result["test flows"]
    assert result["summary"]["accuracy"] > 0.9


def test_train_refuses_a_single_type():
    flows = made_up_flows()
    try:
        b2.train(flows[flows["label"] == "DoS Hulk"])
    except ValueError:
        return
    raise AssertionError("train() should refuse a single attack type")


def test_saved_model_loads_back():
    flows = made_up_flows()
    saved = b2.train(flows)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "batch2.joblib"
        b2.save_model(saved, path)
        loaded = b2.load_model(path)
        assert not path.with_suffix(".tmp").exists()
    assert loaded["types"] == saved["types"]
    assert (b2.predict_types(loaded, flows) == b2.predict_types(saved, flows)).all()


def test_watch_retrains_once_per_new_hour():
    flows = made_up_flows()
    reads = []

    def read(until):
        reads.append(until)
        return flows[flows["orig_timestamp"] < until]

    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "batch2.joblib"
        tuesday_10 = pd.Timestamp("2017-07-04 10:00", tz="UTC")   # only Tuesday's two types so far
        until = b2.retrain_once(None, tuesday_10, read, "extratrees", 2, output)
        assert until == tuesday_10 and b2.load_model(output)["types"] == ["FTP-Patator", "SSH-Patator"]
        assert b2.retrain_once(until, tuesday_10, read, "extratrees", 2, output) == tuesday_10   # same hour: nothing
        wednesday_12 = pd.Timestamp("2017-07-05 12:00", tz="UTC")
        until = b2.retrain_once(until, wednesday_12, read, "extratrees", 2, output)
        saved = b2.load_model(output)
    assert reads == [tuesday_10, wednesday_12]   # read once per new hour
    assert saved["types"] == ["DoS Hulk", "FTP-Patator", "SSH-Patator"] and saved["trained_until"] == str(wednesday_12)


def test_biggest_mixups_lists_only_errors():
    confusion = pd.DataFrame([[8, 2], [0, 5]],
                             index=pd.Index(["A", "B"], name="true type"),
                             columns=pd.Index(["A", "B"], name="predicted type"))
    mixups = b2.biggest_mixups(confusion)
    assert mixups[["true type", "predicted type", "flows"]].values.tolist() == [["A", "B", 2]]
    assert mixups["% of the true type"].tolist() == [20.0]
