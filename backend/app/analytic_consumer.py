
import json
import os
import time

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from sqlalchemy.orm import Session

from .database import SessionLocal, Base, engine
from .models import AreaMetric


KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)


def create_consumer():

    for attempt in range(10):
        try:
            return KafkaConsumer(
                "ride_analytics",

                bootstrap_servers=KAFKA_SERVERS,

                auto_offset_reset="latest",

                enable_auto_commit=True,

                value_deserializer=lambda value: json.loads(
                    value.decode("utf-8")
                ),

                group_id="rideflow-analytics-group"
            )

        except NoBrokersAvailable:
            print(f"Waiting for Kafka... Attempt {attempt + 1}/10")
            time.sleep(3)

    raise RuntimeError("Unable to connect to Kafka")


def save_metric(db: Session, event):

    metric = AreaMetric(
        area=event["area"],
        request_count=event["request_count"],
        window_start=event.get("window_start", "running_total")
    )

    db.add(metric)
    db.commit()


def main():

    Base.metadata.create_all(bind=engine)

    consumer = create_consumer()

    print("RideFlow Analytics Consumer Started")

    for message in consumer:

        db = SessionLocal()

        try:
            event = message.value

            print("Received event:", event)

            save_metric(db, event)

        except Exception as e:
            db.rollback()
            print("analytic processing Error:", e)

        finally:
            db.close()


if __name__ == "__main__":
    main()
