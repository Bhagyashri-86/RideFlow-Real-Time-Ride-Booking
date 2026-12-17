
import time
import json

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from .config import KAFKA_BOOTSTRAP_SERVERS

KAFKA_SERVERS = KAFKA_BOOTSTRAP_SERVERS

producer = None


def get_producer():
    global producer

    if producer is not None:
        return producer

    for attempt in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: str(key).encode("utf-8"),
                acks="all"
            )

            print("Kafka connected successfully!")
            return producer

        except NoBrokersAvailable:
            print(f"Waiting for Kafka... Attempt {attempt + 1}/10")
            time.sleep(3)

    raise RuntimeError("Kafka is not available")


def publish_event(topic, event, key):
    kafka_producer = get_producer()

    kafka_producer.send(
        topic,
        key=key,  # key_serializer converts it to bytes
        value=event
    )

    kafka_producer.flush()

    print("Event published successfully!")
