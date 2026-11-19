from confluent_kafka.admin import AdminClient
from common import config
from common.es_utils import get_es

admin = AdminClient({'bootstrap.servers': config.KAFKA_BOOTSTRAP})
topics = admin.list_topics(timeout=10).topics
for name in [config.TOPIC_RAW_LOGS, config.TOPIC_ALERTS_RAW,
             config.TOPIC_ALERTS_ENRICHED, config.TOPIC_INCIDENTS]:
    print('OK' if name in topics else 'MISSING', 'topic', name)

es = get_es()
for name in [config.INDEX_RAW_LOGS, config.INDEX_ALERTS,
             config.INDEX_INCIDENTS, config.INDEX_DAILY_STATS, config.INDEX_CLUSTERS]:
    if es.indices.exists(index=name):
        print('OK', 'index', name, 'documents:', es.count(index=name)['count'])
    else:
        print('MISSING', 'index', name)