"""Batch 2 (Ghada): trains model B on the flows stored in Elasticsearch (psiem-network-flows).

The flows are the network.features messages, already cleaned by Rihem's stage 1 and stored by
the sink, plus the traffic of each flow's computer in the previous 30 s (host windows).
--mode once: trains on the flows before --until (e.g. Monday-Wednesday) for stage 2.
--mode evaluate: trains on 70% of each day and label and tests on the rest.   Commands: see README.md
"""
import argparse
import os
from pathlib import Path

import joblib
import pandas as pd
from elasticsearch import Elasticsearch
from elasticsearch.helpers import scan
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report

from batch.evaluate import recall_per_attack, scores
from common.kafka_io import ES_URL
from common.prediction import predict_flow_frame
from common.windows import HOST_COLUMNS, add_previous_host_windows
from stream.stage1_features import load_config

INDEX = "psiem-network-flows"
FIELDS = ["flow_key", "src_ip", "dst_ip", "dst_port", "orig_timestamp", "label", "is_attack",
          "features", "total_length_of_bwd_packet"]  # only what the training uses
BLOCK_SIZE = 100_000  # documents turned into a table at a time, to save memory
NORMAL_FLOWS_PER_HOUR = 50_000  # all attack flows are kept
TRAIN_SHARE = 0.7
SEED = 0


def flows_from_documents(documents: list[dict]) -> pd.DataFrame:
    """One row per flow, with the features as columns."""
    rows = [{**{k: v for k, v in d.items() if k != "features"}, **d["features"]} for d in documents]
    flows = pd.DataFrame(rows)
    flows["orig_timestamp"] = pd.to_datetime(flows["orig_timestamp"], utc=True)
    return flows


def flows_query(start: pd.Timestamp | None = None, end: pd.Timestamp | None = None,
                attacks_only: bool = False) -> dict:
    """The Elasticsearch query: start <= orig_timestamp < end (None = no limit), only attacks if asked."""
    time_range = ({"gte": start.isoformat()} if start is not None else {}) | \
                 ({"lt": end.isoformat()} if end is not None else {})
    filters = ([{"range": {"orig_timestamp": time_range}}] if time_range else []) + \
              ([{"term": {"is_attack": 1}}] if attacks_only else [])
    return {"query": {"bool": {"filter": filters}}}


def read_flows(es: Elasticsearch, start: pd.Timestamp | None = None, end: pd.Timestamp | None = None,
               attacks_only: bool = False) -> pd.DataFrame:
    """The stored flows between start and end (only the attacks if asked), sorted by time."""
    query = flows_query(start, end, attacks_only)
    blocks, documents = [], []
    for hit in scan(es, index=INDEX, query=query, _source=FIELDS, size=5000):
        documents.append(hit["_source"])
        if len(documents) == BLOCK_SIZE:
            blocks.append(flows_from_documents(documents))
            documents = []
    if documents:
        blocks.append(flows_from_documents(documents))
    if not blocks:
        return pd.DataFrame()
    return pd.concat(blocks, ignore_index=True).sort_values("orig_timestamp", kind="stable", ignore_index=True)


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


def train_model(flows: pd.DataFrame, output_path: str | Path, task: str,
                mode: str = "evaluate", host_windows: bool = True) -> str:
    """Train, save, and return the test scores (none in "once" mode)."""
    flows = prepare_flows(flows, task, host_windows)
    is_train = pd.Series(True, index=flows.index) if mode == "once" else split_per_day_and_label(flows)
    model = fit_model(flows[is_train], task, host_windows)
    save_model(model, output_path)
    if mode == "once":
        return ""
    return evaluation_report(model, flows[~is_train])


def main() -> None:
    parser = argparse.ArgumentParser(description="Train model B on the flows stored in Elasticsearch.")
    parser.add_argument("--output", required=True, help="Where to save the trained model.")
    parser.add_argument("--task", choices=("binary", "multiclass"), required=True,
                        help="binary: attack or not; multiclass: which attack.")
    parser.add_argument("--mode", choices=("once", "evaluate"), default="evaluate",
                        help="once: train on everything; evaluate: train 70%%, test 30%%.")
    parser.add_argument("--until", help="Use only the flows before this time, e.g. 2017-07-06 (Thursday).")
    parser.add_argument("--no-host-windows", action="store_true",
                        help="Use only Rihem's 25 features.")
    args = parser.parse_args()

    es = Elasticsearch(ES_URL)
    es.info()  # check that Elasticsearch is running
    until = pd.Timestamp(args.until, tz="UTC") if args.until else None
    flows = read_flows(es, end=until)
    if flows.empty:
        raise SystemExit(f"No flows in {INDEX}: run the replay, Rihem's stage 1 and the sink first.")
    print(f"Read {len(flows):,} flows from {INDEX}, {flows['orig_timestamp'].min()} to {flows['orig_timestamp'].max()}")

    report = train_model(flows, args.output, args.task, args.mode, not args.no_host_windows)
    print(f"Mode: {args.mode}, host windows: {not args.no_host_windows}")
    print(report)
    print(f"Saved model to {args.output}")


if __name__ == "__main__":
    main()
