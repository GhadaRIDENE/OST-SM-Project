import json
import time

from common import config
from common.kafka_utils import make_consumer
from common.es_utils import get_es, bulk_index


def normalize(rec):
    '''Turn any raw event into one common, small shape.'''
    if 'winlog' in rec:  # an event from Winlogbeat (live laptop)
        host = rec.get('host', {}).get('name', 'unknown')
        return {
            '@timestamp': rec.get('@timestamp'),
            'dataset': 'live',
            'host_name': host,
            'source_type': 'winlogbeat',
            'event_code': str(rec.get('winlog', {}).get('event_id', '')),
            'summary': str(rec.get('message', ''))[:500],
            'raw': rec,
        }
    dataset = rec.get('dataset', 'unknown')
    if dataset == 'cicids2017':
        summary = (str(rec.get('src_ip')) + ' to ' + str(rec.get('dst_ip')) +
                   ' port ' + str(rec.get('Destination Port')) + ' ' +
                   str(rec.get('true_label')))
    elif dataset == 'lanl':
        summary = (str(rec.get('src_computer')) + ' to ' +
                   str(rec.get('dst_computer')) +
                   ' ' + str(rec.get('auth_type')) + ' ' +
                   str(rec.get('success')) +
                   ' ' + str(rec.get('true_label')))
    else:
        summary = str(rec)[:200]
    return {
        '@timestamp': rec.get('timestamp'),
        'dataset': dataset,
        'host_name': rec.get('host_name', 'unknown'),
        'source_type': rec.get('source_type', 'replay'),
        'event_code': '',
        'true_label': rec.get('true_label', ''),
        'summary': summary,
        'raw': rec,
    }


def main():
    es = get_es()
    consumer = make_consumer('raw-sink', [config.TOPIC_RAW_LOGS])
    batch = []
    last_flush = time.time()
    total = 0
    print('raw sink started, waiting for messages (Ctrl+C to stop)')
    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                try:
                    batch.append(normalize(json.loads(msg.value().decode('utf-8'))))
                except Exception as error:
                    print('skipped a message:', error)
            if batch and (len(batch) >= 200 or time.time() - last_flush > 2):
                bulk_index(es, config.INDEX_RAW_LOGS, batch)
                total += len(batch)
                print('saved so far:', total)
                batch = []
            if not batch:
                last_flush = time.time()
    except KeyboardInterrupt:
        print('stopping')
    finally:
        if batch:
            bulk_index(es, config.INDEX_RAW_LOGS, batch)
        consumer.close()


if __name__ == '__main__':
    main()