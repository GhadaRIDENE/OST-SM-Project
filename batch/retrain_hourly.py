"""Hourly retraining (Ghada): after each hour of dataset time, trains model B again on all the
flows stored so far in Elasticsearch.

Each model is saved in its own file, models/hourly/until-<hour>.joblib, so stage 2 can give
each flow a model trained only on the flows before its hour.

    python -m batch.retrain_hourly
"""
import logging
import time

import pandas as pd
from elasticsearch import Elasticsearch
from elasticsearch.helpers import scan

from batch.training import fit_model, prepare_flows, save_model
from common.kafka_io import ES_URL, setup_logging
from common.prediction import HOURLY_FOLDER, hourly_model_path

logger = logging.getLogger(__name__)

INDEX = "psiem-network-flows"
LATENESS = pd.Timedelta("1min")  # an hour is complete once flows 1 min after its end are stored
FIELDS = ["flow_key", "src_ip", "dst_ip", "dst_port", "orig_timestamp", "label", "is_attack",
          "features", "total_length_of_bwd_packet"]


def complete_until(newest_flow: pd.Timestamp) -> pd.Timestamp:
    """End of the last hour whose flows have all been stored."""
    return (newest_flow - LATENESS).floor("h")


def flows_from_documents(documents: list[dict]) -> pd.DataFrame:
    """One row per flow, with the features as columns (like the CSVs after Rihem's cleaning)."""
    rows = [{**{k: v for k, v in d.items() if k != "features"}, **d["features"]} for d in documents]
    flows = pd.DataFrame(rows)
    flows["orig_timestamp"] = pd.to_datetime(flows["orig_timestamp"], utc=True)
    return flows


def newest_flow_time(es: Elasticsearch) -> pd.Timestamp | None:
    if not es.indices.exists(index=INDEX):
        return None
    result = es.search(index=INDEX, size=0, aggs={"newest": {"max": {"field": "orig_timestamp"}}})
    newest = result["aggregations"]["newest"].get("value_as_string")
    return pd.Timestamp(newest) if newest else None


def read_flows(es: Elasticsearch, start: pd.Timestamp | None, end: pd.Timestamp) -> list[dict]:
    """The stored flows with start <= orig_timestamp < end."""
    time_range = {"lt": end.isoformat()} | ({"gte": start.isoformat()} if start is not None else {})
    hits = scan(es, index=INDEX, query={"query": {"range": {"orig_timestamp": time_range}}}, _source=FIELDS)
    return [hit["_source"] for hit in hits]


def main() -> None:
    setup_logging()
    es = Elasticsearch(ES_URL)
    es.info()  # check that Elasticsearch is running
    flows = pd.DataFrame()  # every flow read so far
    trained_until = None
    logger.info("Hourly retraining started: %s -> %s", INDEX, HOURLY_FOLDER)
    try:
        while True:
            newest = newest_flow_time(es)
            until = complete_until(newest) if newest is not None else None
            if until is None or (trained_until is not None and until <= trained_until):
                time.sleep(10)  # no new complete hour yet
                continue

            new_documents = read_flows(es, trained_until, until)  # only the flows not read yet
            if new_documents:
                flows = pd.concat([flows, flows_from_documents(new_documents)], ignore_index=True)
            trained_until = until
            if flows.empty:
                continue
            try:
                model = fit_model(prepare_flows(flows, "binary"), "binary")
            except ValueError:  # example Monday: no attack seen yet
                logger.info("Until %s: %d flows, not both classes yet", until, len(flows))
                continue
            model["trained_until"] = str(until)
            path = hourly_model_path(until)
            save_model(model, path)
            logger.info("Model trained on %d flows until %s, saved to %s", len(flows), until, path)
    except KeyboardInterrupt:
        logger.info("Stopped (Ctrl+C).")


if __name__ == "__main__":
    main()
