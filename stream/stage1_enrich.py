import json
import time

from common import config
from common.kafka_utils import make_consumer, make_producer, send_json
from common.es_utils import get_es, bulk_index
from stream.alert_filter import AlertFilter
from stream.alert_enrich import enrich_alert
from stream.alert_adapter import normalize_incoming


def main():
    es = get_es()
    consumer = make_consumer('stage1', [config.TOPIC_ALERTS_RAW])
    producer = make_producer()
    alert_filter = AlertFilter()
    batch = []  

    last_flush = time.time()
    last_report = time.time()

    print('stage 1 started: alerts.raw -> filter -> enrich -> alerts.enriched + Elasticsearch')
    print('stage 1 started: alerts-raw -> filter -> enrich -> alerts-enriched + Elasticsearch')
    print('stage 1 started: alerts-raw -> filter -> enrich -> alerts-enriched + Elasticsearch')
    print('minimum score:', alert_filter.min_score)
    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                try:
                    alert = json.loads(msg.value().decode('utf-8'))
                except Exception:
                    alert_filter.dropped['invalid'] += 1
                    alert = None
                if alert is not None:
                    alert = normalize_incoming(alert)
                    keep, _reason = alert_filter.check(alert)
                    if keep:
                        enriched = enrich_alert(alert)
                        send_json(producer, config.TOPIC_ALERTS_ENRICHED, enriched)
                        batch.append(enriched)

            now = time.time()
            if batch and (len(batch) >= 100 or now - last_flush > 2):
                bulk_index(es, config.INDEX_ALERTS, batch, id_field='alert_id')
                batch = []
            if not batch:
                last_flush = now
            if now - last_report > 10:
                print('kept:', alert_filter.kept, '| dropped:', alert_filter.dropped)
                last_report = now
    except KeyboardInterrupt:
        print('stopping')
    finally:
        if batch:
            bulk_index(es, config.INDEX_ALERTS, batch, id_field='alert_id')
        producer.flush()
        consumer.close()


if __name__ == '__main__':
    main()