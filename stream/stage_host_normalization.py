
"""Validate and normalize incoming LANL host events."""

from datetime import datetime, timezone


def normalize_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be an ISO 8601 string")

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError("Timestamp must contain a timezone")

    return (parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"))


def normalize_lanl_event(event):
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")

    if event.get("dataset") != "lanl":
        raise ValueError("Expected a LANL event")

    host=event.get("host")

    if not isinstance(host, str) or not host.strip():
        raise ValueError("Missing host")

    return {
        **event,
        "host": host.strip(),
        "timestamp": normalize_timestamp(event.get("timestamp")),
        "orig_timestamp": normalize_timestamp(event.get("orig_timestamp")),
    }



def main():
    import json
    import os
    from confluent_kafka import Consumer, KafkaException
    from common import config
    from common.kafka_utils import make_producer

    input_topic = os.getenv(
        "SLIM_STAGE1_INPUT_TOPIC", "lanl.raw"
    )
    output_topic = os.getenv(
        "SLIM_STAGE1_OUTPUT_TOPIC", "host.events"
    )
    group_id = os.getenv(
        "SLIM_STAGE1_GROUP", "slim-stage1"
    )

    consumer=Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    producer=make_producer()

    consumer.subscribe([input_topic])

    print("Stage 1: lanl.raw -> host.events")

    try:
        while True:
            msg=consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                raise KafkaException(msg.error())

            event=json.loads(
                msg.value().decode("utf-8")
            )

            cleaned=normalize_lanl_event(event)

            errors=[]

            def delivery_report(error, message):
                if error is not None:
                    errors.append(error)

            producer.produce(
                output_topic,
                key=cleaned["host"],
                value=json.dumps(cleaned).encode("utf-8"),
                on_delivery=delivery_report,
            )

            if producer.flush(10) != 0 or errors:
                raise RuntimeError("Message delivery failed")

            consumer.commit(
                message=msg,
                asynchronous=False,
            )

            print(f"Normalized event: {cleaned['host']}")

    except KeyboardInterrupt:
        print("Stopping Stage 1")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
