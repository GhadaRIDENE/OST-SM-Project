"""Batch 2 (Ghada): trains model B on the CSVs, cleaned with Rihem's code, plus the host windows.
--mode once: trains on all the given days (Monday-Wednesday) for stage 2.
--mode evaluate: trains on 70% of each day and tests on the rest.   Commands: see README.md"""
import argparse
import os
from collections.abc import Sequence
from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report

from batch.evaluate import recall_per_attack, scores
from common.prediction import predict_flow_frame
from common.windows import HOST_COLUMNS, add_previous_host_windows
from stream.stage1_features import EXTRA, IDENTITY, clean_frame, load_config, snake

NORMAL_FLOWS_PER_HOUR = 50_000  # all attack flows are kept
TRAIN_SHARE = 0.7
SEED = 0


def used_columns() -> set[str]:
    """The CSV columns the training needs (about 40 of 91), so all five days fit in memory."""
    config = load_config()
    features = [snake(column) for column in config["source_columns"]]
    return set(features + config["cleaning"]["negative_to_zero"] + IDENTITY + EXTRA + ["label"])


def load_flows(paths: Sequence[str | Path]) -> pd.DataFrame:
    """Read and clean the CSVs, sorted by time."""
    used = used_columns()
    frames = [clean_frame(pd.read_csv(path, usecols=lambda column: snake(column) in used,
                                      dtype={"Timestamp": str}, low_memory=False))
              for path in paths]
    flows = pd.concat(frames, ignore_index=True)
    flows["orig_timestamp"] = pd.to_datetime(flows["timestamp"], utc=True)  # time in the dataset
    return flows.sort_values("orig_timestamp", kind="stable", ignore_index=True)


def sample_normal_flows(flows: pd.DataFrame, per_hour: int = NORMAL_FLOWS_PER_HOUR) -> pd.DataFrame:
    """Keep all attack flows and at most 50,000 random normal flows per hour."""
    normal = flows[flows["is_attack"] == 0].sample(frac=1, random_state=SEED)  # shuffle
    position = normal.groupby(normal["orig_timestamp"].dt.floor("h")).cumcount()
    kept_normal = normal.index[position < per_hour]
    return flows[(flows["is_attack"] == 1) | flows.index.isin(kept_normal)]


def split_per_day_and_label(flows: pd.DataFrame) -> pd.Series:
    """True for the training rows: the first 70% of each day and label."""
    groups = [flows["orig_timestamp"].dt.date, flows["label"]]
    position = flows.groupby(groups).cumcount()
    size = flows.groupby(groups)["label"].transform("size")
    return position < TRAIN_SHARE * size


def make_model() -> RandomForestClassifier:
    return RandomForestClassifier(n_estimators=50, max_samples=0.2, min_samples_leaf=5,
                                  n_jobs=-1, random_state=SEED)


def evaluation_report(model: dict, test: pd.DataFrame) -> str:
    """The test scores (binary: the same as batch/evaluate.py)."""
    predicted = predict_flow_frame(model, test)["model_b_prediction"]
    if model["task"] == "multiclass":
        return classification_report(test["label"], predicted, zero_division=0)
    answers = test[["label", "is_attack"]].assign(model="B", prediction=predicted.to_numpy())
    return f"{scores(answers).to_string()}\n\nRecall per attack type\n{recall_per_attack(answers).to_string()}"


def prepare_flows(flows: pd.DataFrame, task: str, host_windows: bool = True) -> pd.DataFrame:
    """Add the host windows; multiclass keeps only the attacks."""
    if host_windows:
        flows = add_previous_host_windows(flows)
    if task == "multiclass":
        flows = flows[flows["is_attack"] == 1]
    return flows


def fit_model(train: pd.DataFrame, task: str, host_windows: bool = True) -> dict:
    """Train model B."""
    target = "is_attack" if task == "binary" else "label"
    train = sample_normal_flows(train)
    if train[target].nunique() < 2:
        raise ValueError("The training data needs at least two classes.")
    feature_columns = load_config()["features"] + (HOST_COLUMNS if host_windows else [])
    return {
        "model": make_model().fit(train[feature_columns], train[target]),
        "feature_columns": feature_columns,
        "task": task,
        "target": target,
        "host_windows": host_windows,
        "trained_until": str(train["orig_timestamp"].max()),
    }


def save_model(model: dict, path: str | Path) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, f"{destination}.tmp")
    os.replace(f"{destination}.tmp", destination)  # so stage 2 never reads a half-saved file


def train_model(
    input_paths: Sequence[str | Path],
    output_path: str | Path,
    task: str,
    mode: str = "evaluate",
    host_windows: bool = True,
) -> str:
    """Train, save, and return the test scores (none in "once" mode)."""
    flows = prepare_flows(load_flows(input_paths), task, host_windows)
    is_train = pd.Series(True, index=flows.index) if mode == "once" else split_per_day_and_label(flows)
    model = fit_model(flows[is_train], task, host_windows)
    save_model(model, output_path)
    if mode == "once":
        return ""
    return evaluation_report(model, flows[~is_train])


def main() -> None:
    parser = argparse.ArgumentParser(description="Train model B on CIC-IDS2017 flows.")
    parser.add_argument("--input", nargs="+", required=True, help="Daily CIC-IDS2017 CSV files.")
    parser.add_argument("--output", required=True, help="Where to save the trained model.")
    parser.add_argument("--task", choices=("binary", "multiclass"), required=True,
                        help="binary: attack or not; multiclass: which attack.")
    parser.add_argument("--mode", choices=("once", "evaluate"), default="evaluate",
                        help="once: train on everything; evaluate: train 70%%, test 30%%.")
    parser.add_argument("--no-host-windows", action="store_true",
                        help="Use only Rihem's 25 features.")
    args = parser.parse_args()

    report = train_model(args.input, args.output, args.task, args.mode, not args.no_host_windows)
    print(f"Mode: {args.mode}, host windows: {not args.no_host_windows}")
    print(report)
    print(f"Saved model to {args.output}")


if __name__ == "__main__":
    main()
