"""Check that Kafka is up and ready for the pipeline.

Run after `docker compose up -d`:  python infra/check_kafka.py     (needs: pip install kafka-python)

1. connects to Kafka on localhost:9092;
2. checks that every topic in infra/kafka/topics.txt exists, with the right number of partitions;
3. sends one test message and reads it back, on a temporary topic that is deleted afterwards
   (so no test message ends up in the real topics).
"""
import sys
import time
import uuid
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.serializer import DefaultSerializer, JsonSerializer

BOOTSTRAP = "localhost:9092"
TOPICS_FILE = Path(__file__).resolve().parent / "kafka" / "topics.txt"


def expected_topics():
    """{topic: partitions} from infra/kafka/topics.txt (the same file kafka-init reads)."""
    topics = {}
    for line in TOPICS_FILE.read_text(encoding="utf-8").splitlines():
        fields = line.split("#", 1)[0].split()
        if fields:
            topics[fields[0]] = int(fields[1]) if len(fields) > 1 else 3
    return topics


def main():
    ok = True
    expected = expected_topics()
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="psiem-check")
    print(f"1. Connected to Kafka at {BOOTSTRAP}")

    # 2. Topics from topics.txt
    existing = set(admin.list_topics())
    partitions = {t["name"]: len(t["partitions"]) for t in admin.describe_topics([t for t in expected if t in existing])}
    print(f"2. Topics ({len(expected)} in {TOPICS_FILE.name}):")
    for topic, want in expected.items():
        if topic not in existing:
            print(f"   {topic:22} MISSING")
            ok = False
        else:
            good = partitions[topic] == want
            ok &= good
            print(f"   {topic:22} {partitions[topic]} partitions {'ok' if good else f'(expected {want})'}")

    # 3. Round trip on a temporary topic
    test_topic = f"psiem.check.{uuid.uuid4().hex[:8]}"
    admin.create_topics([NewTopic(test_topic, num_partitions=1, replication_factor=1)])
    try:
        sent = {"check": "hello kafka", "sent_at": time.time()}
        producer = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                                 key_serializer=DefaultSerializer(),   # text key -> bytes
                                 value_serializer=JsonSerializer())    # dict -> JSON bytes
        producer.send(test_topic, key="192.168.10.5", value=sent).get(timeout=10)
        producer.close()

        consumer = KafkaConsumer(test_topic, bootstrap_servers=BOOTSTRAP,
                                 auto_offset_reset="earliest", consumer_timeout_ms=10_000,
                                 key_deserializer=DefaultSerializer(),
                                 value_deserializer=JsonSerializer())
        received = next(iter(consumer), None)
        consumer.close()

        good = received is not None and received.value == sent
        ok &= good
        print(f"3. Send and read back one message: {'ok' if good else 'FAILED'}")
        if good:
            print(f"   key={received.key}  value={received.value}")
    finally:
        admin.delete_topics([test_topic])
        admin.close()

    print("\nKafka is ready." if ok else "\nSomething is wrong, see above.")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
