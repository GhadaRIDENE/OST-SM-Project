import argparse
from datetime import datetime, timedelta, timezone

from elasticsearch import helpers

from common import config, schema
from common.es_utils import get_es

TERMS = [
    ('alerts_by_label', 'label'),
    ('alerts_by_source', 'source_stage'),
    ('alerts_by_family', 'attack_family'),
    ('alerts_by_severity', 'base_severity'),
    ('alerts_by_host', 'host'),
    ('alerts_by_dataset', 'dataset'),
    ('alerts_by_hour', 'hour'),
    ('alerts_by_src_ip_type', 'src_ip_type'),
]


def resolve_day(text):
    today = datetime.now(timezone.utc).date()
    if text == 'today':
        return today.strftime('%Y-%m-%d')
    if text == 'yesterday':
        return (today - timedelta(days=1)).strftime('%Y-%m-%d')
    datetime.strptime(text, '%Y-%m-%d')  # stops with an error if the format is wrong
    return text


def compute_day(es, day):
    created = schema.now_iso()
    docs = []

    def add(metric, key, count, avg=None):
        docs.append({'day': day, 'metric': metric, 'key': str(key), 'count': int(count),
                     'avg_score': round(float(avg or 0.0), 3), 'created_at': created})

    query = {'range': {'day': {'gte': day, 'lte': day}}}
    aggs = {'score_stats': {'stats': {'field': 'score'}}}
    for metric, field in TERMS:
        aggs[metric] = {'terms': {'field': field, 'size': 100},
                        'aggs': {'avg_score': {'avg': {'field': 'score'}}}}
    result = es.search(index=config.INDEX_ALERTS, size=0, track_total_hits=True,
                       query=query, aggs=aggs)
    total = result['hits']['total']['value']
    if total == 0:
        print(day, ': no alerts, nothing to do')
        return 0
    add('total_alerts', 'all', total, result['aggregations']['score_stats']['avg'])
    for metric, _field in TERMS:
        for bucket in result['aggregations'][metric]['buckets']:
            add(metric, bucket['key'], bucket['doc_count'], bucket['avg_score']['value'])

    next_day = (datetime.strptime(day, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')
    inc_query = {'range': {'start_time': {'gte': day + 'T00:00:00Z', 'lt': next_day + 'T00:00:00Z'}}}
    inc = es.search(index=config.INDEX_INCIDENTS, size=0, track_total_hits=True,
                    query=inc_query,
                    aggs={'by_severity': {'terms': {'field': 'severity', 'size': 10}}})
    add('incidents_total', 'all', inc['hits']['total']['value'])
    for bucket in inc['aggregations']['by_severity']['buckets']:
        add('incidents_by_severity', bucket['key'], bucket['doc_count'])

    actions = []
    for d in docs:
        row_id = d['day'] + '|' + d['metric'] + '|' + d['key']
        actions.append({'_index': config.INDEX_DAILY_STATS, '_id': row_id, '_source': d})
    helpers.bulk(es, actions)
    es.indices.refresh(index=config.INDEX_DAILY_STATS)
    print(day, ': saved', len(docs), 'statistics rows from', total, 'alerts')
    return len(docs)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--day', default='today',
                        help='today, yesterday, a date like 2026-11-09, or all')
    args = parser.parse_args()
    es = get_es()
    if args.day == 'all':
        result = es.search(index=config.INDEX_ALERTS, size=0,
                           aggs={'days': {'terms': {'field': 'day', 'size': 400}}})
        days = sorted(b['key_as_string'] for b in result['aggregations']['days']['buckets'])
        for d in days:
            compute_day(es, d)
    else:
        compute_day(es, resolve_day(args.day))