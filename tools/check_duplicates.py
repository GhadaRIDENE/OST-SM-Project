import json
from collections import Counter

from common import config
from common.kafka_utils import make_consumer, read_json_messages

consumer = make_consumer('dup-check-' + str(int(__import__('time').time())), [config.TOPIC_ALERTS_RAW])
seen = Counter()
total = 0
idle = 0
for alert in read_json_messages(consumer, timeout=1.0):
    total += 1
    seen[str(alert.get('alert_id'))] += 1
    if total >= 3085:
        break
consumer.close()

repeats = {k: v for k, v in seen.items() if v > 1}
print('messages:', total, '| unique alert_ids:', len(seen), '| repeated ids:', len(repeats))
for k, v in list(repeats.items())[:10]:
    print(k, 'appears', v, 'times')