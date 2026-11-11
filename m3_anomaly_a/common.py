import json
import os

from elasticsearch import Elasticsearch
from kafka import KafkaConsumer, KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ES_URL = os.getenv("ES_URL", "http://localhost:9200")

# Topic/index names are a contract with other members; agree on them as a team.
RAW_TOPIC = "events.raw"        # {"timestamp": epoch_s, "host": str, "dst_host": str, ...}
RATES_TOPIC = "rates.host"      # {"window_start": epoch_s, "host": str, "role": "src"|"dst", "count": int}
RATES_INDEX = "psiem-event-rates"
WINDOW_S = 10


def consumer(topic, group):
    return KafkaConsumer(
        topic, bootstrap_servers=KAFKA, group_id=group,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode()),
    )


def producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode(),
    )


def es():
    return Elasticsearch(ES_URL)
