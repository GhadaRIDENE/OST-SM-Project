
"""Store raw LANL events from Kafka in Elasticsearch."""

import json

from confluent_kafka import Consumer, KafkaException, TopicPartition
from elasticsearch import helpers

from common import config
from common.es_utils import get_es


TOPIC = "lanl.raw"
INDEX = "psiem-lanl-events"
GROUP = "slim-sink"
BATCH_SIZE = 500


def store_batch(consumer, es, messages):
    actions = []
    offsets = {}

    for msg in messages:
        if msg.error():
            raise KafkaException(msg.error())

        event = json.loads(msg.value().decode("utf-8"))

        if not isinstance(event, dict):
            raise ValueError("Expected a JSON object")

        if event.get("dataset") != "lanl":
            raise ValueError("Expected a LANL event")

        doc_id = (
            f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
        )

        actions.append({
            "_index": INDEX,
            "_id": doc_id,
            "_source": event,
        })

        key = (msg.topic(), msg.partition())

        offsets[key] = max(
            offsets.get(key, 0),
            msg.offset() + 1
        )

    # Save all documents in one bulk operation.
    helpers.bulk(es, actions)

    # Commit offsets only after successful storage.
    committed = consumer.commit(
        offsets=[
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in offsets.items()
        ],
        asynchronous=False,
    )

    for partition in committed or []:
        if partition.error is not None:
            raise KafkaException(partition.error)

    return len(actions)


def main():
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    consumer.subscribe([TOPIC])
    es = get_es()

    print(f"Reading {TOPIC} -> {INDEX}")

    total = 0

    try:
        while True:
            messages = consumer.consume(
                num_messages=BATCH_SIZE,
                timeout=2.0,
            )

            if messages:
                total += store_batch(consumer, es, messages)
                print(f"Stored {total} LANL events")

    except KeyboardInterrupt:
        print("Stopping LANL sink")

    finally:
        consumer.close()
        es.close()


if __name__ == "__main__":
    main()
