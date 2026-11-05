import random
import time

from common import config
from common.kafka_utils import make_producer, send_json
from tools.fake_alerts import make_alert

VICTIM = 'laptop-luka'
ATTACKER_IP = '8.8.8.8'  # a public address, so the outsider rule applies
TEAM_LAPTOPS = ['laptop-rihem', 'laptop-ghada', 'laptop-hajer', 'laptop-slim']


def burst(producer, host, label, stage, count, low, high, pause=0.05):
    for _ in range(count):
        alert = make_alert(host=host, label=label, stage=stage,
                           score=round(random.uniform(low, high), 3))
        alert['src_ip'] = ATTACKER_IP
        alert['dst_ip'] = '192.168.10.50'
        send_json(producer, config.TOPIC_ALERTS_RAW, alert)
        time.sleep(pause)
    producer.flush()
    print('sent', count, label, 'alerts from', stage, 'for', host)


if __name__ == '__main__':
    producer = make_producer()
    print('step 1: port scan')
    burst(producer, VICTIM, 'PortScan', 'model_a', 5, 0.6, 0.8)
    burst(producer, VICTIM, 'Anomaly', 'anomaly_a', 4, 0.55, 0.75)
    time.sleep(2)
    print('step 2: password guessing')
    burst(producer, VICTIM, 'BruteForce', 'model_a', 12, 0.8, 0.97)
    burst(producer, VICTIM, 'BruteForce', 'model_b', 10, 0.8, 0.97)
    time.sleep(2)
    print('step 3: flood')
    burst(producer, VICTIM, 'DoS', 'model_a', 30, 0.85, 0.99)
    burst(producer, VICTIM, 'DoS', 'model_b', 20, 0.85, 0.99)
    print('step 4: harmless noise on the other team laptops')
    for host in TEAM_LAPTOPS:
        burst(producer, host, 'Anomaly', 'anomaly_b', 1, 0.55, 0.6)
    print('scenario finished')