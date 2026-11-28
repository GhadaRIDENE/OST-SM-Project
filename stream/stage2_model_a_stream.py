"""Stage 2 on Kafka: network.features -> model A -> network.predictions-a (+ alerts.raw).

Reads the clean flows written by stage 1 and, for each flow, runs model A from stage2_model_a.py
(predict first, then learn the true label). Writes one prediction per flow, and one alert per
attacker -> victim pair per minute with flows predicted as attack (see AlertGrouper). Ghada's
sink copies network.predictions-a into Elasticsearch (`psiem-network-predictions`), so this
script talks only to Kafka.

    python -m stream.stage2_model_a_stream                  # continue with the saved model, until Ctrl+C
    python -m stream.stage2_model_a_stream --fresh          # final run: new empty model, read network.features from the start
    python -m stream.stage2_model_a_stream --idle-exit 15   # stop after 15 s without new messages (for tests)

- Consumer group `rihem-stage2`.
- The model and Kafka's bookmark (offsets) are saved together, every `--save-every` seconds (also
  when no new flow arrives) and on Ctrl+C or a container stop (SIGTERM, sent by Docker and
  Kubernetes): first the model file, then the offsets. After a crash, stage 2 goes back to the last
  save and learns the flows after it again, so the model never skips a flow. The flows after the
  last save get their prediction twice; that is harmless, because the sink stores each prediction
  under `A-<flow_key>` and Luka drops repeated `alert_id`s.
- `--fresh` starts an empty model AND reads network.features from its first message, so the model
  learns every flow from Monday on, even if this group has read the topic before.
- Keys (team rule: the host the message is about): predictions `src_ip`, alerts `host` (= dst_ip).
- A minute's alerts are sent once the flows show that the minute is over. When no flow arrives
  for IDLE_FLUSH_SECONDS (the replay ended), and on Ctrl+C, the groups still open are sent too.
- A broken message is counted and skipped, never a crash.
"""
import argparse
import os
import signal
import time
from pathlib import Path

from kafka import ConsumerRebalanceListener, KafkaConsumer, KafkaProducer
from kafka.errors import CommitFailedError
from kafka.serializer import DefaultSerializer, JsonSerializer

from stream.stage2_model_a import MODEL_FILE, ModelA

IDLE_FLUSH_SECONDS = 10   # no new flow for this long: send the alert groups still open


def stop_like_ctrl_c(signum, frame):
    """A container stop (SIGTERM) ends the program like Ctrl+C, so the model is saved first."""
    raise KeyboardInterrupt


class StartFromBeginning(ConsumerRebalanceListener):
    """For --fresh: once Kafka hands us the partitions, go back to their first message."""

    def __init__(self, consumer):
        self.consumer = consumer
        self.done = False

    def on_partitions_revoked(self, revoked):
        pass

    def on_partitions_assigned(self, assigned):
        if not self.done and assigned:
            self.consumer.seek_to_beginning(*assigned)
            self.done = True


def run(in_topic, predictions_topic, alerts_topic, bootstrap, group, model_file, fresh, save_every, idle_exit):
    model = ModelA.load_or_new(model_file, fresh=fresh)
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="earliest",     # first run of the group: start from the oldest message
        enable_auto_commit=False,         # offsets are saved by us, together with the model
        key_deserializer=DefaultSerializer(),
        value_deserializer=JsonSerializer(),
    )
    consumer.subscribe([in_topic], listener=StartFromBeginning(consumer) if fresh else None)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        linger_ms=20,
    )
    start_text = "new empty model" if model.flows_learned == 0 else f"saved model ({model.flows_learned:,} flows learned)"
    print(f"stage 2: reading '{in_topic}', writing '{predictions_topic}' and '{alerts_topic}' "
          f"(group '{group}'), {start_text}. Ctrl+C to stop.")

    read = predicted = alerts = broken = 0

    def send_alerts(finished):
        nonlocal alerts
        for alert in finished:
            producer.send(alerts_topic, key=alert["host"], value=alert)
            alerts += 1

    def save():
        producer.flush()       # predictions and alerts are safely in Kafka...
        model.save(model_file)  # ...the model (with its open alert groups) is on disk...
        try:
            consumer.commit()  # ...only then remember how far we got
        except CommitFailedError:
            # Kafka briefly took the partitions away (e.g. a busy laptop): keep running, the next save
            # retries; at worst a restart reads a few flows again (harmless, see the top of this file)
            print("  offsets not saved this time (Kafka moved the partitions), the next save retries")

    start = last_report = last_save = last_message = time.perf_counter()
    unsaved = False   # flows processed since the last save
    try:
        while True:
            batches = consumer.poll(timeout_ms=1000, max_records=500)
            now = time.perf_counter()
            if not batches:
                if now - last_message >= IDLE_FLUSH_SECONDS:
                    if model.alerts.open:
                        send_alerts(model.alerts.close())   # the replay ended: no flow will close these minutes
                    if unsaved:                              # ...and save the last flows too
                        save()
                        last_save, unsaved = now, False
                if idle_exit and now - last_message >= idle_exit:
                    print(f"No new message for {idle_exit}s, stopping.")
                    break
                continue
            last_message = now

            for records in batches.values():
                for record in records:
                    read += 1
                    try:
                        prediction, finished = model.process(record.value)
                    except Exception as error:   # broken message: skip it, keep running
                        broken += 1
                        if broken <= 5:
                            print(f"  skipped broken message at offset {record.offset}: {error!r}")
                        continue
                    producer.send(predictions_topic, key=prediction["src_ip"], value=prediction)
                    predicted += 1
                    send_alerts(finished)
            unsaved = True

            if now - last_save >= save_every:
                save()
                last_save, unsaved = now, False
            if now - last_report >= 10:
                accuracy = model.rolling.value
                accuracy_text = f"{accuracy:.2%}" if accuracy is not None else "-"
                print(f"  {read:,} read, {predicted:,} predicted, {alerts:,} alerts, {broken:,} broken, "
                      f"rolling accuracy {accuracy_text} ({read / (now - start):,.0f} flows/s)")
                last_report = now
    except KeyboardInterrupt:
        print("Stopped (Ctrl+C or container stop).")
    finally:
        try:
            send_alerts(model.alerts.close())   # stopping: send the groups still open
            save()
        finally:
            producer.close()
            consumer.close()
        print(f"Done: {read:,} read, {predicted:,} predicted, {alerts:,} alerts, {broken:,} broken. "
              f"Model saved to {model_file} ({model.flows_learned:,} flows learned).")


def main():
    parser = argparse.ArgumentParser(description="Stage 2: model A on network.features.")
    parser.add_argument("--in-topic", default="network.features")
    parser.add_argument("--predictions-topic", default="network.predictions-a")
    parser.add_argument("--alerts-topic", default="alerts.raw")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--group", default="rihem-stage2")
    parser.add_argument("--model-file", type=Path, default=MODEL_FILE)
    parser.add_argument("--fresh", action="store_true",
                        help="start with a new empty model and read the input topic from its first message")
    parser.add_argument("--save-every", type=float, default=60,
                        help="save the model and the offsets every this many seconds (default: 60)")
    parser.add_argument("--idle-exit", type=float, default=0,
                        help="stop after this many seconds without new messages (default: never)")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, stop_like_ctrl_c)
    run(args.in_topic, args.predictions_topic, args.alerts_topic, args.bootstrap, args.group,
        args.model_file, args.fresh, args.save_every, args.idle_exit)


if __name__ == "__main__":
    main()
