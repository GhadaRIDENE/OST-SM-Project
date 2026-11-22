import argparse
import random
import time
import uuid

from common import config, schema
from common.kafka_utils import make_producer, send_json

HOSTS = ['laptop-luka', 'laptop-ghada', 'laptop-rihem', 'laptop-hajer',
         'laptop-slim', '192.168.10.50', '192.168.10.51']
STAGES = ['model_a', 'model_b', 'anomaly_a', 'anomaly_b']
LABELS = ['BENIGN'] * 2 + ['DoS'] * 3 + ['BruteForce'] * 3 + ['PortScan'] * 2 + ['Anomaly'] * 3
DATASETS = ['live', 'cicids2017', 'lanl']


def make_alert(host=None, label=None, stage=None, score=None):
    label = label or random.choice(LABELS)
    stage = stage or random.choice(STAGES)
    if stage.startswith('anomaly'):
        label = 'Anomaly' if label == 'BENIGN' else label
    return {
        'alert_id': uuid.uuid4().hex[:12],
        'timestamp': schema.now_iso(),
        'source_stage': stage,
        'dataset': random.choice(DATASETS),
        'host': host or random.choice(HOSTS),
        'src_ip': random.choice(['192.168.1.20', '10.0.0.5', '172.16.4.9', '8.8.8.8', '203.0.113.7']),
        'dst_ip': random.choice(['192.168.10.50', '192.168.10.51', '10.0.0.1']),
        'label': label,
        'score': round(score if score is not None else random.random(), 3),
        'details': {'note': 'fake alert for testing'},
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--count', type=int, default=50, help='how many alerts (0 = forever)')
    parser.add_argument('--rate', type=float, default=2.0, help='alerts per second')
    parser.add_argument('--dup', type=float, default=0.1, help='chance of sending a duplicate')
    args = parser.parse_args()

    producer = make_producer()
    sent = 0
    last = None
    while args.count == 0 or sent < args.count:
        alert = make_alert()
        if last is not None and random.random() < args.dup:
            alert = last  # same alert_id again = a duplicate
        send_json(producer, config.TOPIC_ALERTS_RAW, alert)
        last = alert
        sent += 1
        print(sent, alert['source_stage'], alert['host'], alert['label'], alert['score'])
        time.sleep(1.0 / args.rate)
    producer.flush()