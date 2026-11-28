import json
from datetime import datetime, timezone

from common import config
from common.kafka_utils import make_producer, send_json

producer = make_producer()
now = datetime.now(timezone.utc)
events = []
for i in range(5):
    events.append({"@timestamp": now.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
                   "dataset": "live", "host": {"name": "test-laptop"},
                   "winlog": {"event_id": "4625", "computer_name": "test-laptop"}})
events.append({"@timestamp": now.isoformat().replace("+00:00", "Z"), "dataset": "live",
               "host": {"name": "test-laptop"}, "winlog": {"event_id": "7045", "computer_name": "test-laptop"}})
events.append({"@timestamp": now.isoformat().replace("+00:00", "Z"), "dataset": "live",
               "host": {"name": "test-laptop"}, "winlog": {"event_id": "1116", "computer_name": "test-laptop"}})
for e in events:
    send_json(producer, config.TOPIC_RAW_LOGS, e)
producer.flush()
print("sent", len(events), "test events to", config.TOPIC_RAW_LOGS)