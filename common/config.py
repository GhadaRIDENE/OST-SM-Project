import os

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
ES_URL = os.getenv('ES_URL', 'http://localhost:9200')

TOPIC_RAW_LOGS = 'raw-logs'
TOPIC_ALERTS_RAW = 'alerts-raw'
TOPIC_ALERTS_ENRICHED = 'alerts-enriched'
TOPIC_INCIDENTS = 'incidents'

INDEX_RAW_LOGS = 'psiem-raw-logs'
INDEX_ALERTS = 'psiem-alerts'
INDEX_INCIDENTS = 'psiem-incidents'
INDEX_DAILY_STATS = 'psiem-daily-stats'
INDEX_CLUSTERS = 'psiem-alert-clusters'