from common import config
from common.kafka_utils import make_producer, send_json, make_consumer, read_json_messages

producer = make_producer()
for i in range(3):
    send_json(producer, config.TOPIC_RAW_LOGS, {'hello': 'from python', 'number': i})
producer.flush() 
print('Sent 3 messages')

consumer = make_consumer('hello-test-group', [config.TOPIC_RAW_LOGS])
count = 0
for message in read_json_messages(consumer):
    print('Received:', message)
    count += 1
    if count >= 3:
        break
consumer.close()