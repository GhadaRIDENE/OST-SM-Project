"""Stage 1 on Kafka: network.raw -> prepare features -> network.features.

Reads raw flows (sent by collectors/replay_cicids_kafka.py), applies the stage 1 rules from
stage1_features.py (the code tested in notebook rihem_03), and writes one clean message per flow.

    python -m stream.stage1_features_stream                  # runs until Ctrl+C
    python -m stream.stage1_features_stream --idle-exit 15   # stops after 15 s without new messages (for tests)

- Consumer group `rihem-stage1`: Kafka remembers how far stage 1 got, so after a restart it
  continues where it stopped instead of starting over.
- Offsets are saved only after the batch's clean messages are written ("at least once"):
  if stage 1 crashes, nothing is lost; at worst a few flows are prepared twice.
- The output key is the same as the input key (`src_ip`).
- Protocol 0 flows are dropped (no output). A broken message is counted and skipped, never a crash.

Time fields (team rules, infra/README.md):
- `timestamp`: when the flow entered Kafka, i.e. when the replay sent it ("live" time), in ISO 8601 UTC.
  It comes from the time Kafka stores with every message, so the replay needs no extra field.
  Kibana plots this time, and stage 2 measures latency from it.
- `orig_timestamp`: the flow's original time in the 2017 dataset, in ISO 8601.
`FeaturePreparer.prepare` (tested in notebook 03) keeps the CSV time in `timestamp`;
this script moves it to `orig_timestamp` before sending.
"""
import argparse
import os
import signal
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import CommitFailedError
from kafka.serializer import DefaultSerializer, JsonSerializer

from stream.stage1_features import FeaturePreparer

DATASET = "cicids2017"


def stop_like_ctrl_c(signum, frame):
    """A container stop (SIGTERM, sent by Docker and Kubernetes) ends the program like Ctrl+C."""
    raise KeyboardInterrupt


def iso_utc(epoch_ms):
    """Kafka message time (milliseconds since 1970) -> '2026-11-14T15:00:00.123Z'"""
    return datetime.fromtimestamp(epoch_ms / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def add_time_fields(message, kafka_time_ms):
    """Set the team's time fields on a prepared message (see the module docstring)."""
    message["orig_timestamp"] = str(message.pop("timestamp")).replace(" ", "T")   # '2017-07-04 12:01:40' -> ISO
    message["timestamp"] = iso_utc(kafka_time_ms)
    message["dataset"] = DATASET
    return message


def run(in_topic, out_topic, bootstrap, group, idle_exit):
    prep = FeaturePreparer()
    consumer = KafkaConsumer(
        in_topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="earliest",     # first run: start from the oldest message
        enable_auto_commit=False,         # we save offsets ourselves, after writing
        key_deserializer=DefaultSerializer(),
        value_deserializer=JsonSerializer(),
    )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        linger_ms=20,
    )
    print(f"stage 1: reading '{in_topic}', writing '{out_topic}' (group '{group}'). Ctrl+C to stop.")

    read = written = dropped = broken = 0
    start = last_report = last_message = time.perf_counter()
    try:
        while True:
            batches = consumer.poll(timeout_ms=1000, max_records=500)
            now = time.perf_counter()
            if not batches:
                if idle_exit and now - last_message >= idle_exit:
                    print(f"No new message for {idle_exit}s, stopping.")
                    break
                continue
            last_message = now

            for records in batches.values():
                for record in records:
                    read += 1
                    try:
                        message = prep.prepare(record.value)
                        if message is not None:
                            add_time_fields(message, record.timestamp)
                    except Exception as error:   # broken message: skip it, keep running
                        broken += 1
                        if broken <= 5:
                            print(f"  skipped broken message at offset {record.offset}: {error!r}")
                        continue
                    if message is None:          # protocol 0
                        dropped += 1
                        continue
                    producer.send(out_topic, key=message["src_ip"], value=message)
                    written += 1

            producer.flush()     # clean messages are safely in Kafka...
            try:
                consumer.commit()    # ...only then remember how far we got
            except CommitFailedError:
                # Kafka briefly took the partitions away (e.g. a busy laptop): keep running, the next
                # batch commits; at worst a few flows are prepared twice ("at least once", see above)
                print("  offsets not saved this time (Kafka moved the partitions), the next batch retries")

            if now - last_report >= 10:
                print(f"  {read:,} read, {written:,} written, {dropped:,} dropped, {broken:,} broken "
                      f"({read / (now - start):,.0f} flows/s)")
                last_report = now
    except KeyboardInterrupt:
        print("Stopped (Ctrl+C or container stop).")
    finally:
        producer.flush()
        producer.close()
        consumer.close()
        print(f"Done: {read:,} read, {written:,} written, {dropped:,} dropped (protocol 0), {broken:,} broken")


def main():
    parser = argparse.ArgumentParser(description="Stage 1: prepare features from network.raw.")
    parser.add_argument("--in-topic", default="network.raw")
    parser.add_argument("--out-topic", default="network.features")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="rihem-stage1")
    parser.add_argument("--idle-exit", type=float, default=0,
                        help="stop after this many seconds without new messages (default: never)")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, stop_like_ctrl_c)
    run(args.in_topic, args.out_topic, args.bootstrap, args.group, args.idle_exit)


if __name__ == "__main__":
    main()
