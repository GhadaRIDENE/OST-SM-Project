import json
import os
from datetime import datetime, timezone

from elasticsearch import Elasticsearch
from kafka import KafkaConsumer, KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ES_URL = os.getenv("ES_URL", "http://localhost:9200")

# Topics are listed in infra/kafka/topics.txt (automatic creation is off). Hajer owns both.
# Message keys are the host (team rule).
RAW_TOPIC = os.getenv("RAW_TOPIC", "lanl.raw")        # LANL replay -> stage 1 (and Slim)
RATES_TOPIC = os.getenv("RATES_TOPIC", "host.rates")  # stage 1 -> stage 2
STAGE1_GROUP = os.getenv("STAGE1_GROUP", "hajer-stage1")  # team rule: <member>-<stage>
SCORES_TOPIC = os.getenv("SCORES_TOPIC", "host.anomaly-scores-a")  # stage 2 output
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts.raw")             # shared alert inbox (format: Luka's schema)
STAGE2_GROUP = os.getenv("STAGE2_GROUP", "hajer-stage2")
MODEL_PATH = os.getenv("MODEL_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                    "..", "data", "model_a_final.joblib"))  # trained in batch/anomaly_a_train.py
DATASET = "lanl"
WINDOW_S = 10


def iso(seconds):
    """Team time format: 2026-11-03T10:15:30Z"""
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def consumer(topic, group):
    return KafkaConsumer(
        topic, bootstrap_servers=KAFKA, group_id=group,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode()),
    )


def producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=20,  # group messages into small batches
        compression_type=os.getenv("KAFKA_COMPRESSION") or None,  # e.g. "gzip": far less disk for long replays
    )


def es():
    return Elasticsearch(ES_URL)
