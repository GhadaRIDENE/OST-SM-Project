"""Sink (Ghada): copies the messages of a Kafka topic into Elasticsearch.
Run: python -m stream.sink_elasticsearch"""
import logging
import sys

from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

from common.kafka_io import ES_URL, make_consumer, setup_logging

logger = logging.getLogger(__name__)


def document_id(message: dict) -> str:
    """The same message always gets the same id, so it is never stored twice."""
    parts = [message.get("model"), message.get("variant"), message["flow_key"]]
    return "-".join(str(part) for part in parts if part)


def main(topic: str = "network.features", index: str = "psiem-network-flows") -> None:
    setup_logging()
    es = Elasticsearch(ES_URL)
    es.info()  # check that Elasticsearch is running
    consumer = make_consumer([topic], f"ghada-sink-{topic}", enable_auto_commit=False)
    logger.info("Sink started: %s -> %s", topic, index)
    try:
        while True:
            messages = [
                record.value
                for records in consumer.poll(timeout_ms=1000, max_records=1000).values()
                for record in records
                if record.value is not None
            ]
            if not messages:
                continue
            documents = [{"_index": index, "_id": document_id(m), "_source": m} for m in messages]
            written, errors = bulk(es, documents, raise_on_error=False)
            consumer.commit()  # mark as read only once they are stored
            logger.info("%d documents written, %d rejected", written, len(errors))
            for error in errors[:3]:
                logger.warning("Rejected: %s", error)
    except KeyboardInterrupt:
        logger.info("Stopped (Ctrl+C).")
    finally:
        consumer.close()


if __name__ == "__main__":
    main(*sys.argv[1:3])
