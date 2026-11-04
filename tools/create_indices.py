import argparse

from common import config
from common.es_utils import get_es

KEYWORD = {'type': 'keyword'}
DATE = {'type': 'date'}
DAY = {'type': 'date', 'format': 'yyyy-MM-dd'}
INT = {'type': 'integer'}
FLOAT = {'type': 'float'}

MAPPINGS = {
    config.INDEX_RAW_LOGS: {
        'properties': {
            '@timestamp': DATE,
            'dataset': KEYWORD,
            'host_name': KEYWORD,
            'source_type': KEYWORD,
            'event_code': KEYWORD,
            'true_label': KEYWORD,
            'summary': {'type': 'text'},
            'raw': {'type': 'object', 'enabled': False},
        }
    },
    config.INDEX_ALERTS: {
        'properties': {
            'alert_id': KEYWORD,
            'timestamp': DATE,
            'source_stage': KEYWORD,
            'dataset': KEYWORD,
            'host': KEYWORD,
            'src_ip': KEYWORD,
            'dst_ip': KEYWORD,
            'label': KEYWORD,
            'score': FLOAT,
            'details': {'type': 'object', 'enabled': False},
            # added by your stage 1 (enrichment)
            'attack_family': KEYWORD,
            'src_ip_type': KEYWORD,
            'dst_ip_type': KEYWORD,
            'base_severity': KEYWORD,
            'base_points': INT,
            'day': DAY,
            'hour': INT,
            'enriched_at': DATE,
        }
    },
    config.INDEX_INCIDENTS: {
        'properties': {
            'incident_id': KEYWORD,
            'host': KEYWORD,
            'start_time': DATE,
            'end_time': DATE,
            'duration_seconds': INT,
            'alert_count': INT,
            'sources': KEYWORD,
            'labels': KEYWORD,
            'datasets': KEYWORD,
            'families': KEYWORD,
            'alert_ids': KEYWORD,
            'max_score': FLOAT,
            'avg_score': FLOAT,
            'severity': KEYWORD,
            'severity_points': INT,
            'status': KEYWORD,
            'updated_at': DATE,
        }
    },
    config.INDEX_DAILY_STATS: {
        'properties': {
            'day': DAY,
            'metric': KEYWORD,
            'key': KEYWORD,
            'count': INT,
            'avg_score': FLOAT,
            'created_at': DATE,
        }
    },
    config.INDEX_CLUSTERS: {
        'properties': {
            'alert_id': KEYWORD,
            'timestamp': DATE,
            'day': DAY,
            'host': KEYWORD,
            'source_stage': KEYWORD,
            'label': KEYWORD,
            'score': FLOAT,
            'hour': INT,
            'cluster_id': INT,
            'cluster_name': KEYWORD,
            'k': INT,
            'run_at': DATE,
        }
    },
}

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--reset', action='store_true',
                        help='delete the indices first (ALL DATA IN THEM IS LOST)')
    args = parser.parse_args()

    es = get_es()
    for name, mapping in MAPPINGS.items():
        exists = es.indices.exists(index=name)
        if exists and args.reset:
            es.indices.delete(index=name)
            exists = False
            print('deleted', name)
        if exists:
            print('already exists, skipped:', name)
        else:
            es.indices.create(index=name, mappings=mapping)
            print('created:', name)