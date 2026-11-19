import subprocess
import sys
import time
import urllib.request
from pathlib import Path

NS = 'psiem'
TOPICS = ['beats.raw', 'alerts.raw', 'alerts.enriched', 'alerts.incidents']
K8S_DIR = Path(__file__).resolve().parent


def run(cmd):
    print('$', ' '.join(cmd))
    subprocess.run(cmd, check=True)


def apply_files(pattern):
    for path in sorted(K8S_DIR.glob(pattern)):
        run(['kubectl', 'apply', '-f', str(path)])


def wait_for_es():
    for _ in range(60):
        try:
            urllib.request.urlopen('http://localhost:9200', timeout=3)
            print('Elasticsearch answers')
            return
        except Exception:
            time.sleep(5)
    sys.exit('Elasticsearch did not answer after 5 minutes')


if __name__ == '__main__':
    apply_files('[0-4]*.yaml')
    run(['kubectl', '-n', NS, 'rollout', 'status', 'deployment/kafka', '--timeout=300s'])
    run(['kubectl', '-n', NS, 'rollout', 'status', 'statefulset/elasticsearch', '--timeout=300s'])
    run(['kubectl', '-n', NS, 'rollout', 'status', 'deployment/kibana', '--timeout=300s'])
    for topic in TOPICS:
        run(['kubectl', '-n', NS, 'exec', 'deploy/kafka', '--',
             '/opt/kafka/bin/kafka-topics.sh', '--create', '--if-not-exists',
             '--topic', topic, '--bootstrap-server', 'localhost:9092',
             '--partitions', '3', '--replication-factor', '1'])
    wait_for_es()
    run([sys.executable, '-m', 'common.create_indices'])
    apply_files('[5-9]*.yaml')
    print('Done. Import kibana/psiem-dashboards.ndjson in Kibana.')