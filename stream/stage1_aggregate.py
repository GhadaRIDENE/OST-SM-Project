"""Stage 1 (Ghada): reads flows from network.features, writes to network.host-windows.
Every 30 seconds of dataset time, it counts each computer's traffic and sends one summary.
A summary is sent only when all its flows have arrived.   Run: python -m stream.stage1_aggregate"""
import logging
import os
import time

import pandas as pd

from common.kafka_io import make_consumer, make_producer, setup_logging, to_iso, utc_now_iso
from common.windows import aggregate_host_windows

logger = logging.getLogger(__name__)

INPUT_TOPIC = os.getenv("STAGE1_INPUT_TOPIC", "network.features")
OUTPUT_TOPIC = os.getenv("STAGE1_OUTPUT_TOPIC", "network.host-windows")
GROUP_ID = os.getenv("STAGE1_GROUP_ID", "ghada-stage1")
WINDOW_SIZE = os.getenv("STAGE1_WINDOW_SIZE", "30s")
ALLOWED_LATENESS = os.getenv("STAGE1_ALLOWED_LATENESS", "1min")    # extra wait after a window ends
ACTIVE_SECONDS = float(os.getenv("STAGE1_ACTIVE_SECONDS", "10"))  # a partition quiet longer is not waited for
IDLE_FLUSH_SECONDS = float(os.getenv("STAGE1_IDLE_FLUSH", "30"))  # no flow this long: send all open windows


class HostWindowAggregator:
    """Puts flows into 30 s windows and summarises each window once it is complete."""

    def __init__(self, window: str = WINDOW_SIZE, allowed_lateness: str = ALLOWED_LATENESS) -> None:
        self.window = window
        self.window_size = pd.Timedelta(window)
        self.allowed_lateness = pd.Timedelta(allowed_lateness)
        self.open_windows: dict[pd.Timestamp, list[dict]] = {}  # window start -> its flows
        self.newest_by_partition: dict[int, pd.Timestamp] = {}  # newest flow time per partition
        self.published_until: pd.Timestamp | None = None  # end of the last window sent
        self.dropped_flows = 0  # flows too late or without a time

    def add(self, message: dict, partition: int = 0) -> None:
        """Add one flow to its window."""
        flow = {key: value for key, value in message.items() if key != "features"}
        flow.update(message.get("features", {}))  # Rihem's features + the other fields, in one dict
        flow_time = pd.to_datetime(flow.get("orig_timestamp"), errors="coerce", utc=True)
        if pd.isna(flow_time):
            self.dropped_flows += 1  # no time: cannot place it in a window
            return
        window_start = flow_time.floor(self.window)
        if self.published_until is not None and window_start < self.published_until:
            self.dropped_flows += 1  # too late: its window was already sent
            return

        self.open_windows.setdefault(window_start, []).append(flow)
        newest = self.newest_by_partition.get(partition)
        if newest is None or flow_time > newest:
            self.newest_by_partition[partition] = flow_time

    def complete_until(self, active_partitions: list[int]) -> pd.Timestamp | None:
        """Time up to which all flows have arrived: the newest time of the slowest active partition.
        A quiet partition is not waited for, so a late flow on it can be dropped (trade-off)."""
        if not self.newest_by_partition:
            return None
        if not active_partitions:  # nothing left to read
            return max(self.newest_by_partition.values())
        if any(p not in self.newest_by_partition for p in active_partitions):
            return None  # a partition not read yet: wait
        return min(self.newest_by_partition[p] for p in active_partitions)

    def close_windows(self, until: pd.Timestamp | None = None, all_windows: bool = False) -> list[dict]:
        """Summarise the windows complete at time `until` (or all of them), oldest first."""
        summaries = []
        for start in sorted(self.open_windows):
            end = start + self.window_size
            is_complete = until is not None and end + self.allowed_lateness <= until
            if not (all_windows or is_complete):
                break  # later windows cannot be complete either
            flows = self.open_windows.pop(start)
            summaries.extend(self.summarise(start, flows))
            self.published_until = end
        return summaries

    def summarise(self, start: pd.Timestamp, flows: list[dict]) -> list[dict]:
        """One message per host for one window."""
        table = aggregate_host_windows(pd.DataFrame(flows), window=self.window)
        return [
            {
                "timestamp": utc_now_iso(),
                "orig_timestamp": to_iso(start),
                "window_start": to_iso(start),
                "window_end": to_iso(start + self.window_size),
                "dataset": flows[0].get("dataset", "cicids2017"),
                **row,
            }
            for row in table.drop(columns="window_start").to_dict(orient="records")
        ]


def main() -> None:
    setup_logging()
    consumer = make_consumer([INPUT_TOPIC], GROUP_ID)
    producer = make_producer()
    aggregator = HostWindowAggregator()

    def publish(summaries: list[dict]) -> None:
        for summary in summaries:
            producer.send(OUTPUT_TOPIC, key=summary["host"], value=summary)
        if summaries:
            producer.flush()
            logger.info("Published %d host windows (dropped flows: %d)",
                        len(summaries), aggregator.dropped_flows)

    last_flow_by_partition: dict[int, float] = {}  # when each partition last gave a flow

    def active_partitions() -> list[int]:
        """A partition is active if it has unread flows or sent one in the last ACTIVE_SECONDS."""
        active = []
        for partition in consumer.assignment():
            highwater = consumer.highwater(partition)
            position = consumer.position(partition)
            has_unread_messages = highwater is None or position < highwater
            seconds_since_last_flow = time.monotonic() - last_flow_by_partition.get(partition.partition, 0)
            received_recently = seconds_since_last_flow < ACTIVE_SECONDS
            if has_unread_messages or received_recently:
                active.append(partition.partition)
        return active

    logger.info("Stage 1 started: %s -> %s, %s windows", INPUT_TOPIC, OUTPUT_TOPIC, WINDOW_SIZE)
    last_flow = time.monotonic()
    try:
        while True:
            batches = consumer.poll(timeout_ms=1000)
            for partition, records in batches.items():
                for record in records:
                    if record.value is not None:
                        aggregator.add(record.value, partition.partition)
                        last_flow = time.monotonic()
                        last_flow_by_partition[partition.partition] = last_flow
            if batches:
                until = aggregator.complete_until(active_partitions())
                publish(aggregator.close_windows(until))
            elif time.monotonic() - last_flow >= IDLE_FLUSH_SECONDS:
                # the replay ended: send all open windows without waiting (trade-off)
                publish(aggregator.close_windows(all_windows=True))
    except KeyboardInterrupt:
        logger.info("Stopped (Ctrl+C).")
    finally:
        publish(aggregator.close_windows(all_windows=True))
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
