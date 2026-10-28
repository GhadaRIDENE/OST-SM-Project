import argparse
import json
import time

from confluent_kafka import KafkaError
from common.kafka_utils import make_consumer


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('topic', help='name of the topic, for example raw-logs')
    parser.add_argument('--n', type=int, default=5, help='how many messages to show')
    parser.add_argument('--latest', action='store_true', help='only new messages')
    parser.add_argument('--dataset', default='', help='only show this dataset, for example cicids2017')
    args = parser.parse_args()

    # a new group name every time, so we always start from the beginning
    consumer = make_consumer('peek-' + str(int(time.time())), [args.topic],
                             from_start=not args.latest)

    shown = 0
    checked = 0
    quiet_since = time.time()
    while shown < args.n and time.time() - quiet_since < 15:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print('error:', msg.error())
            continue
        quiet_since = time.time()
        checked += 1
        text = msg.value().decode('utf-8', errors='replace')
        if args.dataset:
            try:
                if json.loads(text).get('dataset') != args.dataset:
                    continue
            except ValueError:
                continue
        shown += 1
        print('--- message', shown, '---')
        print(text[:700])

    consumer.close()
    print('checked:', checked, 'shown:', shown)