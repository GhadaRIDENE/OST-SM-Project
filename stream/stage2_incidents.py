import json
import time

from common import config, schema
from common.kafka_utils import make_consumer, make_producer, send_json
from common.es_utils import get_es, bulk_index
from stream.incident_builder import IncidentBuilder
from stream.severity import severity_points, severity_level


def save_changes(builder, producer, es):
    '''Save every incident that changed since the last time.'''
    docs = []
    for incident in builder.pop_changed():
        doc = builder.to_document(incident)
        points = severity_points(incident)
        doc['severity_points'] = points
        doc['severity'] = severity_level(points)
        doc['updated_at'] = schema.now_iso()
        docs.append(doc)
        send_json(producer, config.TOPIC_INCIDENTS, doc)
    if docs:
        bulk_index(es, config.INDEX_INCIDENTS, docs, id_field='incident_id')
    return len(docs)


def main():
    es = get_es()
    consumer = make_consumer('stage2', [config.TOPIC_ALERTS_ENRICHED])
    producer = make_producer()
    builder = IncidentBuilder()
    last_save = time.time()
    last_report = time.time()
<<<<<<< HEAD
    print('stage 2 started: alerts.enriched -> alerts.incidents')
=======
    print('stage 2 started: alerts-enriched -> incidents')
>>>>>>> origin/luka
    print('gap between alerts of one incident (seconds):', builder.gap)
    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                try:
                    alert = json.loads(msg.value().decode('utf-8'))
                    builder.add_alert(alert)
                except Exception as error:
                    print('skipped a message:', error)
            now = time.time()
            if now - last_save > 2:
                builder.close_idle()
                save_changes(builder, producer, es)
                last_save = now
            if now - last_report > 10:
                print('open incidents:', len(builder.open))
                last_report = now
    except KeyboardInterrupt:
        print('stopping')
    finally:
        save_changes(builder, producer, es)
        producer.flush()
        consumer.close()


if __name__ == '__main__':
    main()