import os

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
ES_URL = os.getenv('ES_URL', 'http://localhost:9200')

TOPIC_RAW_LOGS = 'beats.raw'
TOPIC_ALERTS_RAW = 'alerts.raw'
TOPIC_ALERTS_ENRICHED = 'alerts.enriched'
TOPIC_INCIDENTS = 'alerts.incidents'

INDEX_RAW_LOGS = 'psiem-raw-logs'
INDEX_ALERTS = 'psiem-alerts'
INDEX_INCIDENTS = 'psiem-incidents'
INDEX_DAILY_STATS = 'psiem-daily-stats'
INDEX_CLUSTERS = 'psiem-alert-clusters'

MIN_SCORE = float(os.getenv('MIN_SCORE', '0.5'))
DEDUP_CACHE_SIZE = int(os.getenv('DEDUP_CACHE_SIZE', '20000'))
INCIDENT_GAP_SECONDS = int(os.getenv('INCIDENT_GAP_SECONDS', '300'))