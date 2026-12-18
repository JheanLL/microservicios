import json
import os

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

BROKERS = os.getenv("KAFKA_BOOTSTRAP", "kafka-local:9092,kafka-2:9092,kafka-3:9092")
PAYMENTS = "godeporte-pagos"
RESERVATIONS = "godeporte-reservas"


def producer(**settings):
    return Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 8000, **settings})


def publish(client, topic, key, payload):
    result = []
    client.produce(topic, key=str(key), value=json.dumps(payload),
                   on_delivery=lambda error, message: result.append((error, message)))
    if client.flush(9) or not result:
        raise RuntimeError("Kafka no confirmó la publicación.")
    error, message = result[0]
    if error is not None:
        raise KafkaException(error)
    return message


def consume(topic, group, handler, stop):
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": group,
                       "enable.auto.commit": False, "auto.offset.reset": "earliest",
                       "session.timeout.ms": 6000, "heartbeat.interval.ms": 2000})
    client.subscribe([topic])
    try:
        while not stop.is_set():
            message = client.poll(1)
            if message is None:
                continue
            try:
                if message.error():
                    raise KafkaException(message.error())
                handler(json.loads(message.value()))
                client.commit(message=message, asynchronous=False)
            except Exception as error:
                print(f"Kafka {topic}: {type(error).__name__}; se reintentará el offset.")
                if not message.error():
                    partition = TopicPartition(message.topic(), message.partition(), message.offset())
                    try:
                        client.seek(partition)
                    except KafkaException:
                        # Rejoin from the last committed offset after losing the assignment.
                        client.unsubscribe()
                        client.subscribe([topic])
                stop.wait(1)
    finally:
        client.close()
