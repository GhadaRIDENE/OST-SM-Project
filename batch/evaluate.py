"""Evaluation (Ghada, for model A and model B): reads every prediction in network.predictions-a
and network.predictions-b, keeps Thursday + Friday (dataset time) and the flows every model
answered, and prints per model: the scores, the recall per attack type and the detection delay.
Run: python -m batch.evaluate"""
import time

import pandas as pd
from sklearn.metrics import f1_score

from common.kafka_io import make_consumer, setup_logging

TOPICS = ["network.predictions-a", "network.predictions-b"]
IDLE_SECONDS = 15  # stop reading after this long without a new message


def read_predictions(topics: list[str] = TOPICS) -> pd.DataFrame:
    """All the messages of the topics, from the start (this group never saves its position)."""
    consumer = make_consumer(topics, "ghada-evaluate", enable_auto_commit=False)
    messages, last_message = [], time.monotonic()
    while time.monotonic() - last_message < IDLE_SECONDS:
        for records in consumer.poll(timeout_ms=1000).values():
            messages += [record.value for record in records if record.value is not None]
            last_message = time.monotonic()
    consumer.close()
    return pd.DataFrame(messages)


def thursday_and_friday(predictions: pd.DataFrame) -> pd.DataFrame:
    """One answer per model and flow, on Thursday + Friday, for the flows every model answered."""
    model = predictions["model"]
    if "variant" in predictions:  # model B has two versions: B-once and B-hourly
        model = model + ("-" + predictions["variant"]).fillna("")
    p = predictions.assign(model=model, orig_timestamp=pd.to_datetime(predictions["orig_timestamp"], utc=True))
    p = p[p["orig_timestamp"].dt.dayofweek.isin([3, 4])]  # Thursday, Friday
    p = p.drop_duplicates(["model", "flow_key"], keep="last")  # a flow answered twice after a restart
    answered_by = p.groupby("flow_key")["model"].transform("nunique")
    return p[answered_by == p["model"].nunique()]


def scores(p: pd.DataFrame) -> pd.DataFrame:
    rows = {}
    for model, g in p.groupby("model"):
        attack = g["is_attack"] == 1
        rows[model] = {
            "flows": len(g),
            "accuracy": (g["prediction"] == g["is_attack"]).mean(),
            "attacks caught": g.loc[attack, "prediction"].mean(),
            "false alarms": g.loc[~attack, "prediction"].mean(),
            "F1": f1_score(g["is_attack"], g["prediction"], zero_division=0),
        }
        if "latency_ms" in g:  # only live predictions have a latency
            rows[model]["median latency (ms)"] = g["latency_ms"].median()
    return pd.DataFrame(rows).T


def recall_per_attack(p: pd.DataFrame) -> pd.DataFrame:
    """Share of each attack type's flows predicted as attack."""
    attacks = p[p["is_attack"] == 1]
    return attacks.pivot_table(index="label", columns="model", values="prediction", aggfunc="mean")


def detection_delays(p: pd.DataFrame) -> pd.DataFrame:
    """Per attack and day, seconds of dataset time from its first flow to the first flow flagged.
    Empty = never detected."""
    attacks = p[p["is_attack"] == 1].assign(day=p["orig_timestamp"].dt.date)
    started = attacks.groupby(["day", "label"])["orig_timestamp"].min()
    flagged = attacks[attacks["prediction"] == 1]
    first_flagged = flagged.groupby(["day", "label", "model"])["orig_timestamp"].min().unstack("model")
    first_flagged = first_flagged.reindex(index=started.index, columns=sorted(p["model"].unique()))
    return first_flagged.sub(started, axis=0).apply(lambda column: column.dt.total_seconds())


def main() -> None:
    setup_logging()
    predictions = read_predictions()
    if predictions.empty:
        print("No predictions found in", TOPICS)
        return
    p = thursday_and_friday(predictions)
    print(f"{len(predictions):,} predictions read, {p['flow_key'].nunique():,} Thursday + Friday flows "
          f"answered by every model: {', '.join(sorted(p['model'].unique()))}\n")
    with pd.option_context("display.float_format", "{:.4f}".format, "display.width", 200):
        print("Scores\n", scores(p), "\n")
        print("Recall per attack type\n", recall_per_attack(p), "\n")
    print("Detection delay (seconds of dataset time, empty = never detected)\n",
          detection_delays(p).round(1).to_string(na_rep=""))


if __name__ == "__main__":
    main()
