"""Batch 2 (Rihem): names the attack type of a flow (fine-grained classification).

Model A (stage 2) only says normal / attack. This job trains a model that names the attack type
(`FTP-Patator`, `DoS Hulk`, ...), so stage 2 can put it in the alert `label`.

- Model (notebook rihem_05): Extra Trees (Geurts, Ernst & Wehenkel 2006, "Extremely randomized
  trees"), balanced: the best accuracy of the models tested, the same results with any
  scikit-learn version, ~6 s to train. Also available: `--model forest` (balanced Random Forest,
  Breiman 2001: better on the rarest types) and `--model boosting` (gradient boosting, Friedman 2001 /
  Ke et al. 2017: results change with the scikit-learn version).
- Data: the attack flows stored in Elasticsearch (`psiem-network-flows`: the network.features
  messages, stored by Ghada's sink), read with Ghada's `read_flows(..., attacks_only=True)`.
  `--source csv` reads the CSVs instead (offline, no Elasticsearch): `clean_frame` gives the same
  numbers as stage 1 (notebook rihem_03).
- Choices (notebook rihem_05): attack flows only (`is_attack = 1`), the 25 features of
  config/features.json, balanced class weights so the tiny types (Heartbleed: 11 flows) are not
  ignored, label names exactly as in the CSVs.

    python -m batch.batch2_attack_types --mode evaluate                 # 70/30 split per day and type: scores + confusion matrix
    python -m batch.batch2_attack_types --mode train                    # train on every stored attack flow, save the model
    python -m batch.batch2_attack_types --mode train --until 2017-07-06 # only the flows before Thursday
    python -m batch.batch2_attack_types --mode evaluate --source csv    # the same from the CSVs
    ... --model forest                                                  # another model (forest or boosting)
    ... --cores 2                                                       # final run: leave CPU for the stream stages
    python -m batch.batch2_attack_types --mode watch --cores 2          # final run: retrain after every complete hour

A type can only be named once the job has trained on it, and each attack type appears on one day
only: retrain after each day is stored.
"""
import argparse
import os
import time
from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import ExtraTreesClassifier, HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.metrics import accuracy_score, confusion_matrix, f1_score, precision_recall_fscore_support
from threadpoolctl import threadpool_limits

from common import config
from stream.stage1_features import clean_frame, load_config, snake

PROJECT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT / "data"
MODEL_FILE = PROJECT / "models" / "batch2_attack_types.joblib"
DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday"]
TRAIN_SHARE = 0.7
SEED = 0


# ---------- reading the attack flows ----------
def load_from_elasticsearch(until: pd.Timestamp | None = None) -> pd.DataFrame:
    """The attack flows stored in psiem-network-flows before `until`, sorted by time."""
    from elasticsearch import Elasticsearch

    try:
        from batch.training import read_flows   # Ghada's reader: the same code for both Batch 2 jobs
    except ImportError:
        raise SystemExit("Reading from Elasticsearch needs Ghada's read_flows() (batch/training.py, "
                         "in dev with her PR). Until then, use --source csv.")

    es = Elasticsearch(config.ES_URL)
    es.info()  # stops here with a clear error if Elasticsearch is not running
    return read_flows(es, end=until, attacks_only=True)


def load_from_csv(until: pd.Timestamp | None = None, data_dir: Path = DATA_DIR) -> pd.DataFrame:
    """The same attack flows from the CSVs, cleaned like stage 1, sorted by time."""
    settings = load_config()
    needed = {snake(c) for c in settings["source_columns"]} | set(settings["cleaning"]["negative_to_zero"]) \
        | {"timestamp", "protocol", "dst_port", "label", "id"}
    frames = []
    for day in DAYS:
        raw = pd.read_csv(data_dir / f"{day}.csv", usecols=lambda c: snake(c) in needed,
                          dtype={"Timestamp": str}, low_memory=False)
        flows = clean_frame(raw, settings)
        frames.append(flows[flows["is_attack"] == 1])
    attacks = pd.concat(frames, ignore_index=True)
    attacks["orig_timestamp"] = pd.to_datetime(attacks["timestamp"], utc=True)   # as stage 1 sends it
    if until is not None:
        attacks = attacks[attacks["orig_timestamp"] < until]
    return attacks.sort_values("orig_timestamp", kind="stable", ignore_index=True)


# ---------- training and scoring ----------
def split_per_day_and_label(flows: pd.DataFrame) -> pd.Series:
    """True for the training rows: the first 70% (in time) of each day and type.
    The same rule as Ghada's model B and notebook rihem_05. `flows` must be sorted by time."""
    groups = [flows["orig_timestamp"].dt.date, flows["label"]]
    position = flows.groupby(groups).cumcount()
    size = flows.groupby(groups)["label"].transform("size")
    return position < TRAIN_SHARE * size


MODELS = ("extratrees", "forest", "boosting")


def make_model(kind: str = "extratrees", seed: int = SEED, cores: int | None = None):
    """extratrees (the Batch 2 model), forest or boosting, with the settings of notebook rihem_05."""
    if kind == "extratrees":
        # Like a forest, but each tree uses all training flows and picks its split points at random
        return ExtraTreesClassifier(n_estimators=50, min_samples_leaf=5, class_weight="balanced",
                                    n_jobs=cores or -1, random_state=seed)
    if kind == "boosting":
        # Without regularisation, the balanced weights make each tiny-type flow weigh ~900 normal
        # ones and boosting over-predicts them (notebook rihem_05: Infiltration F1 0.16).
        # early_stopping=False: all training flows are used, no hidden random validation split.
        return HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, l2_regularization=1.0,
                                              min_samples_leaf=50, class_weight="balanced",
                                              early_stopping=False, random_state=seed)
    if kind == "forest":
        return RandomForestClassifier(n_estimators=50, max_samples=0.2, min_samples_leaf=5,
                                      class_weight="balanced_subsample", n_jobs=cores or -1, random_state=seed)
    raise ValueError(f"Unknown model {kind!r}: use one of {MODELS}")


def train(flows: pd.DataFrame, kind: str = "extratrees", cores: int | None = None) -> dict:
    """Train on these attack flows. Returns what is saved: the model and what it was trained on.
    cores: CPU cores the training may use (None = all)."""
    if flows["label"].nunique() < 2:
        raise ValueError("Batch 2 needs at least two attack types to learn from.")
    features = load_config()["features"]
    model = make_model(kind, cores=cores)
    with threadpool_limits(limits=cores):   # boosting uses every core unless told otherwise
        model.fit(flows[features], flows["label"])
    return {
        "model": model,
        "kind": kind,
        "features": features,
        "types": sorted(flows["label"].unique()),
        "trained_on_flows": len(flows),
        "trained_until": str(flows["orig_timestamp"].max()),
    }


def predict_types(saved: dict, rows: pd.DataFrame) -> pd.Series:
    """The attack type for each row (rows need the 25 feature columns).
    Give many rows at once: one call costs ~20 ms whatever the size, so one flow at a time is too
    slow for the stream (measured: ~22 ms per flow alone, ~0.03 ms per flow in a group of 2,000)."""
    return pd.Series(saved["model"].predict(rows[saved["features"]]), index=rows.index)


def evaluate(flows: pd.DataFrame, kind: str = "extratrees", cores: int | None = None) -> dict:
    """Train on the first 70% of each day and type, score on the last 30%."""
    is_train = split_per_day_and_label(flows)
    saved = train(flows[is_train], kind, cores)
    test = flows[~is_train]
    predicted = predict_types(saved, test)
    types = list(dict.fromkeys(flows["label"]))   # in time order: Tuesday's types first
    precision, recall, f1, support = precision_recall_fscore_support(
        test["label"], predicted, labels=types, zero_division=0)
    return {
        "train flows": int(is_train.sum()),
        "test flows": int((~is_train).sum()),
        "summary": {
            "accuracy": accuracy_score(test["label"], predicted),
            "macro F1 (each type counts the same)": f1_score(test["label"], predicted, average="macro"),
            "weighted F1 (big types count more)": f1_score(test["label"], predicted, average="weighted"),
        },
        "per_type": pd.DataFrame({"test flows": support, "precision": precision, "recall": recall, "F1": f1},
                                 index=pd.Index(types, name="type")),
        "confusion": pd.DataFrame(confusion_matrix(test["label"], predicted, labels=types),
                                  index=pd.Index(types, name="true type"),
                                  columns=pd.Index(types, name="predicted type")),
    }


def biggest_mixups(confusion: pd.DataFrame, top: int = 8) -> pd.DataFrame:
    """The off-diagonal cells with the most flows."""
    cells = confusion.stack().rename("flows").reset_index()
    cells = cells[(cells["true type"] != cells["predicted type"]) & (cells["flows"] > 0)]
    cells["% of the true type"] = (100 * cells["flows"] / cells["true type"].map(confusion.sum(axis=1))).round(1)
    return cells.sort_values("flows", ascending=False).head(top).reset_index(drop=True)


def save_model(saved: dict, path: Path = MODEL_FILE) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    joblib.dump(saved, temporary)
    os.replace(temporary, path)   # stage 2 never reads a half-written file


def load_model(path: Path = MODEL_FILE) -> dict:
    return joblib.load(path)


# ---------- final run: retrain after every complete hour of dataset time ----------
def retrain_once(trained_until, newest_complete_hour, read, kind, cores, output):
    """Retrain if a new hour is complete. Returns the hour the saved model now covers."""
    if newest_complete_hour is None or (trained_until is not None and newest_complete_hour <= trained_until):
        return trained_until
    flows = read(newest_complete_hour)   # all attack flows before that hour
    if flows.empty or flows["label"].nunique() < 2:
        print(f"Until {newest_complete_hour}: {len(flows):,} attack flows, not two types yet", flush=True)
        return newest_complete_hour
    start = time.perf_counter()
    saved = train(flows, kind, cores)
    saved["trained_until"] = str(newest_complete_hour)
    save_model(saved, output)
    print(f"Until {newest_complete_hour}: trained on {len(flows):,} attack flows, {len(saved['types'])} types, "
          f"in {time.perf_counter() - start:.0f}s -> {output}", flush=True)
    return newest_complete_hour


def watch(kind: str, cores: int | None, output: Path, poll_seconds: int = 10) -> None:
    """During the final run: after each complete hour of dataset time stored in Elasticsearch,
    retrain on all attack flows before it. Uses Ghada's helpers, so both retrainings agree on when
    an hour is complete (1 min after its end)."""
    from elasticsearch import Elasticsearch

    try:
        from batch.retrain_hourly import complete_until, newest_flow_time
    except ImportError:
        raise SystemExit("--watch needs Ghada's batch/retrain_hourly.py (in dev with her PR).")
    es = Elasticsearch(config.ES_URL)
    es.info()
    trained_until = None
    print(f"Batch 2 retraining every hour ({kind}, cores: {cores or 'all'}). Ctrl+C to stop.", flush=True)
    try:
        while True:
            newest = newest_flow_time(es)
            hour = complete_until(newest) if newest is not None else None
            trained_until = retrain_once(trained_until, hour, load_from_elasticsearch, kind, cores, output)
            time.sleep(poll_seconds)
    except KeyboardInterrupt:
        print("Stopped (Ctrl+C).")


# ---------- command line ----------
def main() -> None:
    parser = argparse.ArgumentParser(description="Batch 2: train the attack type classifier.")
    parser.add_argument("--mode", choices=("evaluate", "train", "watch"), required=True,
                        help="evaluate: 70/30 split, print the scores; train: train on everything, save the model; "
                             "watch: final run, retrain after every complete hour stored in Elasticsearch")
    parser.add_argument("--source", choices=("elasticsearch", "csv"), default="elasticsearch",
                        help="where to read the attack flows (default: elasticsearch, psiem-network-flows)")
    parser.add_argument("--until", help="only the flows before this dataset time, e.g. 2017-07-06 (Thursday)")
    parser.add_argument("--model", choices=MODELS, default="extratrees",
                        help="extratrees (default, the Batch 2 model), forest or boosting")
    parser.add_argument("--cores", type=int, help="CPU cores the training may use (default: all)")
    parser.add_argument("--output", default=str(MODEL_FILE), help="where to save the model (train mode)")
    args = parser.parse_args()

    if args.mode == "watch":
        watch(args.model, args.cores, Path(args.output))
        return

    until = pd.Timestamp(args.until, tz="UTC") if args.until else None
    flows = load_from_elasticsearch(until) if args.source == "elasticsearch" else load_from_csv(until)
    if flows.empty:
        raise SystemExit("No attack flows found: run the replay, stage 1 and Ghada's sink first.")
    print(f"Read {len(flows):,} attack flows ({flows['label'].nunique()} types) from {args.source}, "
          f"{flows['orig_timestamp'].min()} to {flows['orig_timestamp'].max()}")
    if flows["label"].nunique() < 2:
        raise SystemExit("Not trained: Batch 2 needs at least two attack types, "
                         f"found only {', '.join(flows['label'].unique())}. Store more days first.")

    if args.mode == "train":
        start = time.perf_counter()
        saved = train(flows, args.model, args.cores)
        save_model(saved, args.output)
        print(f"Trained {args.model} on {saved['trained_on_flows']:,} flows until {saved['trained_until']} "
              f"in {time.perf_counter() - start:.0f}s; types: {', '.join(saved['types'])}")
        print(f"Saved to {args.output}")
        return

    start = time.perf_counter()
    result = evaluate(flows, args.model, args.cores)
    print(f"Model: {args.model}, trained and scored in {time.perf_counter() - start:.0f}s")
    with pd.option_context("display.width", 200, "display.max_rows", 100, "display.float_format", "{:.3f}".format):
        print(f"\nTrain: first 70% of each day and type ({result['train flows']:,} flows); "
              f"test: the last 30% ({result['test flows']:,} flows)\n")
        print(pd.Series(result["summary"]).round(4).to_string(), "\n")
        print("Per type\n", result["per_type"].to_string(), "\n")
        print("Biggest mix-ups\n", biggest_mixups(result["confusion"]).to_string(), "\n")
    confusion_file = Path(args.output).with_name("batch2_confusion_matrix.csv")
    confusion_file.parent.mkdir(parents=True, exist_ok=True)
    result["confusion"].to_csv(confusion_file)
    print(f"Full confusion matrix (rows: true type, columns: predicted type) saved to {confusion_file}")


if __name__ == "__main__":
    main()
