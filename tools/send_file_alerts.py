import json
import sys

from common import config
from common.kafka_utils import make_producer, send_json

path = sys.argv[1]
producer = make_producer()
sent = 0
with open(path, encoding='utf-8') as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        send_json(producer, config.TOPIC_ALERTS_RAW, json.loads(line))
        sent += 1
producer.flush()
print('sent', sent, 'alerts to', config.TOPIC_ALERTS_RAW)