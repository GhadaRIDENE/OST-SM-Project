import json
from confluent_kafka import Producer, Consumer
from common import config


def make_producer():
    '''A producer puts messages on a topic.'''
    return Producer({'bootstrap.servers': config.KAFKA_BOOTSTRAP})


def send_json(producer, topic, obj):
    '''Turn a Python dict into JSON text and put it on the topic.'''
    producer.produce(topic, value=json.dumps(obj).encode('utf-8'))
    producer.poll(0)  # lets the producer finish its background work


def make_consumer(group_id, topics, from_start=True):
    '''A consumer takes messages off topics.
    group_id = the name of the reader. Kafka remembers how far each
    group has read, so after a restart it continues where it stopped.'''
    consumer = Consumer({
        'bootstrap.servers': config.KAFKA_BOOTSTRAP,
        'group.id': group_id,
        'auto.offset.reset': 'earliest' if from_start else 'latest',
        'enable.auto.commit': True,
    })
    consumer.subscribe(topics)
    return consumer


def read_json_messages(consumer, timeout=1.0):
    '''Endless loop: gives you one dict at a time as messages arrive.'''
    while True:
        msg = consumer.poll(timeout)
        if msg is None:
            continue
        if msg.error():
            print('Kafka error:', msg.error())
            continue
        try:
            yield json.loads(msg.value().decode('utf-8'))
        except Exception as error:
            print('Skipped a broken message:', error)