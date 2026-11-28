"""Replay CIC-IDS2017 flows into Kafka as if they were live traffic.

Reads each day's CSV, puts the flows in time order (the files are not sorted), and sends
one JSON message per flow to `network.raw`, at a fixed rate.

    python -m collectors.replay_cicids_kafka                               # all 5 days, 500 flows per second (about 70 minutes)
    python -m collectors.replay_cicids_kafka --days tuesday --limit 5000   # quick test: first 5,000 Tuesday flows
    python -m collectors.replay_cicids_kafka --rate 0                      # as fast as possible

Message:
- value: every CSV column, unchanged (stage 1 does the cleaning), plus `day` and `dataset`;
  `day` + `id` is the unique flow key, since `id` restarts each day.
  Values are unchanged, so a few are `NaN` or `Infinity`: Python's json reads them, stage 1 cleans them.
- key: `src_ip` (team rule: the key is the host the message is about), so each machine's flows
  stay in order on one partition.
- time: Kafka stores the moment each message is sent; stage 1 uses it as the flow's live `timestamp`.
"""
import argparse
import os
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday"]


def load_day(day):
    """One day's flows in time order, as a DataFrame (Timestamp kept as the original text)."""
    df = pd.read_csv(DATA_DIR / f"{day}.csv", dtype={"Timestamp": str})
    order = pd.to_datetime(df["Timestamp"]).argsort(kind="stable")
    return df.iloc[order].reset_index(drop=True)


def replay(days, rate, limit, topic, bootstrap):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=DefaultSerializer(),   # src_ip text -> bytes
        value_serializer=JsonSerializer(),    # dict -> JSON bytes
        compression_type="gzip",              # raw flows are big (91 columns); gzip makes them about 5x smaller
        linger_ms=20,                         # group messages into small batches
    )
    sent, sending_time = 0, 0.0   # sending_time leaves out the time spent loading CSVs
    day_start = None              # set while a day is being sent
    # send() only hands the flow to a buffer; Kafka confirms (or refuses) it later. Count the
    # refusals, so a flow that never reached Kafka (e.g. Kafka too slow, timeout) is never silent.
    failed, first_error = 0, None

    def on_error(error):
        nonlocal failed, first_error
        failed += 1
        first_error = first_error or error

    try:
        for day in days:
            t = time.perf_counter()
            df = load_day(day)
            columns = list(df.columns)
            src_ip = columns.index("Src IP")
            print(f"{day}: {len(df):,} flows loaded in {time.perf_counter() - t:.0f}s, sending to '{topic}'")

            day_start, day_sent = time.perf_counter(), 0   # the pace restarts after each load
            last_report = day_start
            for row in df.itertuples(index=False, name=None):
                if limit and sent >= limit:
                    break
                message = dict(zip(columns, row))
                message["day"] = day
                message["dataset"] = "cicids2017"
                producer.send(topic, key=row[src_ip], value=message).add_errback(on_error)
                sent += 1
                day_sent += 1

                # Keep the rate: wait if we are ahead of schedule
                if rate:
                    ahead = day_start + day_sent / rate - time.perf_counter()
                    if ahead > 0.01:
                        time.sleep(ahead)

                now = time.perf_counter()
                if now - last_report >= 10:
                    print(f"  {sent:,} sent, {day_sent / (now - day_start):,.0f} flows/s, now at {message['Timestamp']}"
                          + (f", {failed:,} FAILED so far" if failed else ""))
                    last_report = now
            sending_time += time.perf_counter() - day_start
            day_start = None
            if limit and sent >= limit:
                break
    except KeyboardInterrupt:
        if day_start is not None:
            sending_time += time.perf_counter() - day_start
        print("Stopped by user (Ctrl+C).")
    finally:
        producer.flush()   # waits until Kafka has confirmed or refused every flow
        producer.close()
        print(f"Done: {sent:,} flows sent in {sending_time:,.0f}s of sending "
              f"({sent / max(sending_time, 1e-9):,.0f} flows/s)")
        if failed:
            print(f"WARNING: {failed:,} of these {sent:,} flows did NOT reach Kafka "
                  f"(first error: {first_error!r}). Do not use this run; replay again.")
        else:
            print("All flows confirmed by Kafka.")
    return sent - failed


def main():
    parser = argparse.ArgumentParser(description="Replay CIC-IDS2017 flows into Kafka.")
    parser.add_argument("--days", nargs="+", choices=DAYS, default=DAYS, help="days to replay, in order (default: all)")
    parser.add_argument("--rate", type=float, default=500, help="flows per second, 0 = as fast as possible (default: 500)")
    parser.add_argument("--limit", type=int, default=0, help="stop after this many flows (default: no limit)")
    parser.add_argument("--topic", default="network.raw")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    args = parser.parse_args()
    replay(args.days, args.rate, args.limit, args.topic, args.bootstrap)


if __name__ == "__main__":
    main()
