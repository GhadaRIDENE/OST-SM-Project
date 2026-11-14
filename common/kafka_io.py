"""Kafka helpers shared by Ghada's stream stages (team rules: infra/README.md).

- Addresses come from the environment: KAFKA_BOOTSTRAP and ES_URL (Elasticsearch).
- Messages are JSON objects; every message key is the host it is about.
- `timestamp` = processing time, `orig_timestamp` = dataset time, both ISO 8601 UTC.
"""
import json
import logging
import math
import os
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaConsumer, KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ES_URL = os.getenv("ES_URL", "http://localhost:9200")


def setup_logging() -> None:
    """INFO logs for our stages; only warnings from the very chatty kafka library."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)


def to_iso(time) -> str:
    """Any timestamp -> '2017-07-03T08:00:00Z' (UTC)."""
    time = pd.Timestamp(time)
    time = time.tz_localize("UTC") if time.tzinfo is None else time.tz_convert("UTC")
    return time.strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_now_iso() -> str:
    return to_iso(datetime.now(timezone.utc))


def json_safe(value):
    """NaN / Infinity -> None and numpy numbers -> Python numbers (valid JSON)."""
    if hasattr(value, "item"):  # numpy number
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def encode_value(value: dict) -> bytes:
    return json.dumps({key: json_safe(item) for key, item in value.items()}).encode("utf-8")


def decode_value(raw: bytes) -> dict | None:
    """JSON bytes -> dict, or None for a broken message (skipped, never a crash)."""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def make_consumer(topics: list[str], group_id: str, enable_auto_commit: bool = True) -> KafkaConsumer:
    return KafkaConsumer(
        *topics,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset="earliest",  # first run of a group: start from the oldest message
        enable_auto_commit=enable_auto_commit,
        value_deserializer=decode_value,
    )


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=encode_value,
        linger_ms=20,
    )
