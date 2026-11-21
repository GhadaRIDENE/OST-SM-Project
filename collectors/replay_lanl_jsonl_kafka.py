"""Replay LANL JSONL events into a Kafka topic, preserving original event time.

Example (preview without Kafka):
    python -m collectors.replay_lanl_jsonl_kafka --max 3 --dry-run

Example (local isolated replay topic):
    python -m collectors.replay_lanl_jsonl_kafka --topic slim.lanl.raw --max 1000

Reads the file as a stream rather than loading it into memory. Input must be
chronologically ordered by numeric LANL timestamp for accurate novelty scoring.
"""

from __future__ import annotations
import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path


def lanl_to_event(raw: dict) -> dict:
    """Convert a raw LANL authentication event to Stage 1's input contract."""
    if not isinstance(raw, dict):
        raise ValueError("LANL input must be a JSON object")
    raw_seconds = raw.get("timestamp")
    if isinstance(raw_seconds, bool) or not isinstance(raw_seconds, int) or raw_seconds < 0:
        raise ValueError("LANL timestamp must be a nonnegative integer")
    host = raw.get("host")
    dest = raw.get("dst_host")
    if not isinstance(host, str) or not host.strip():
        raise ValueError("Missing host")
    if not isinstance(dest, str) or not dest.strip():
        raise ValueError("Missing dst_host")

    return {
        **raw,
        "dataset": "lanl",
        "host": host.strip(),
        "dst_host": dest.strip(),
        "orig_time": raw_seconds,
        "orig_timestamp": datetime.fromtimestamp(raw_seconds, timezone.utc)
        .isoformat().replace("+00:00", "Z"),
        "timestamp": datetime.now(timezone.utc)
        .isoformat().replace("+00:00", "Z"),
    }


def iter_events(path: Path, max_events: int):
    previous_seconds = -1
    sent = 0
    with path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
                event = lanl_to_event(raw)
            except (ValueError, TypeError) as error:
                raise ValueError(f"Invalid LANL record at line {line_no}: {error}") from error
            if event["orig_time"] < previous_seconds:
                raise ValueError(
                    f"LANL timestamps are not chronological at line {line_no}: "
                    f"{event['orig_time']} < {previous_seconds}"
                )
            previous_seconds = event["orig_time"]
            yield event
            sent += 1
            if max_events and sent >= max_events:
                return


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("data/lanl_sample.jsonl"))
    parser.add_argument("--topic", default="slim.lanl.raw",
                        help="Isolated test topic; use lanl.raw only for agreed integration")
    parser.add_argument("--max", dest="max_events", type=int, default=1000,
                        help="0 means replay the entire file; default: 1000")
    parser.add_argument("--rate", type=float, default=0,
                        help="Events/second, 0 means no artificial delay")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print sample events without connecting to Kafka")
    args = parser.parse_args()

    if args.max_events < 0 or args.rate < 0:
        parser.error("--max and --rate cannot be negative")
    if not args.input.is_file():
        parser.error(f"File not found: {args.input}")

    producer = None
    failures = []
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            "enable.idempotence": True,
        })

    count = 0
    try:
        for event in iter_events(args.input, args.max_events):
            if args.dry_run:
                print(json.dumps(event, ensure_ascii=False))
            else:
                payload = json.dumps(event).encode("utf-8")
                while True:
                    try:
                        producer.produce(
                            args.topic,
                            key=event["host"].encode("utf-8"),
                            value=payload,
                            on_delivery=lambda err, msg: failures.append(str(err)) if err else None,
                        )
                        break
                    except BufferError:
                        producer.poll(0.5)
                producer.poll(0)
                if failures:
                    raise RuntimeError("Kafka delivery failed: " + failures[0])
            count += 1
            if count % 10_000 == 0:
                print(f"Replayed {count:,} events", flush=True)
            if args.rate:
                time.sleep(1.0 / args.rate)
    finally:
        if producer is not None:
            pending = producer.flush(30)
            if pending:
                raise RuntimeError(f"{pending} Kafka message(s) still undelivered")
            if failures:
                raise RuntimeError("Kafka delivery failed: " + failures[0])

    print(f"{'Previewed' if args.dry_run else 'Published'} {count:,} LANL events", flush=True)
    if not args.dry_run:
        print(f"Kafka topic: {args.topic}", flush=True)


if __name__ == "__main__":
    main()