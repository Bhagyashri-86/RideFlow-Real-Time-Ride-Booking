
import json
import os
import uuid
import logging

from kafka import KafkaProducer
from sqlalchemy.orm import Session

from ..models import Ride, Passenger, Driver
from .driver_matching import find_nearest_driver


logger = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)


# Publish ride event to Kafka
def publish_ride_event(event_data):

    producer = None

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVERS,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            request_timeout_ms=5000,
            max_block_ms=5000
        )

        producer.send(
            "ride-events",
            value=event_data
        )

        producer.flush(timeout=5)

        logger.info("Ride event published successfully")

    except Exception:
        logger.exception("Failed to publish ride event to Kafka")

    finally:
        if producer:
            producer.close()


# Create a new ride
def create_ride(db: Session, ride_data):

    try:
        # Find passenger by name
        passenger = (
            db.query(Passenger)
            .filter(Passenger.name == ride_data.passenger_name)
            .first()
        )

        if not passenger:
            raise ValueError("Passenger not found. Register passenger first.")

        # Find nearest available driver
        nearest_driver = find_nearest_driver(
            db,
            ride_data.pickup_lat,
            ride_data.pickup_lon
        )

        if not nearest_driver:
            raise ValueError("No available drivers found.")

        # Lock and recheck driver availability
        driver = (
            db.query(Driver)
            .filter(
                Driver.id == nearest_driver.id,
                Driver.status == "AVAILABLE"
            )
            .with_for_update()
            .first()
        )

        if not driver:
            raise ValueError("Selected driver is no longer available.")

        # Mark driver as busy
        driver.status = "BUSY"

        # Create ride
        ride = Ride(
            ride_id=str(uuid.uuid4()),
            passenger_name=passenger.name,
            pickup_area=ride_data.pickup_area,
            drop_area=ride_data.drop_area,
            pickup_lat=ride_data.pickup_lat,
            pickup_long=ride_data.pickup_lon,
            driver_name=driver.driver_name,
            status="ASSIGNED"
        )

        db.add(ride)
        db.commit()
        db.refresh(ride)

        # Publish event to Kafka
        publish_ride_event({
            "event": "RIDE_ASSIGNED",
            "ride_id": ride.ride_id,
            "passenger_name": passenger.name,
            "driver_name": driver.driver_name,
            "pickup_area": ride.pickup_area,
            "drop_area": ride.drop_area,
            "pickup_lat": ride.pickup_lat,
            "pickup_long": ride.pickup_long,
            "status": ride.status
        })

        return ride

    except Exception:
        db.rollback()
        raise


# Update ride status
def update_ride_status(db: Session, ride_id: str, new_status: str):

    try:
        ride = (
            db.query(Ride)
            .filter(Ride.ride_id == ride_id)
            .with_for_update()
            .first()
        )

        if not ride:
            return None

        allowed_statuses = [
            "ASSIGNED",
            "STARTED",
            "COMPLETED",
            "CANCELLED"
        ]

        if new_status not in allowed_statuses:
            raise ValueError("Invalid ride status.")

        ride.status = new_status

        # Release driver after completion or cancellation
        if new_status in ["COMPLETED", "CANCELLED"]:

            driver = (
                db.query(Driver)
                .filter(Driver.driver_name == ride.driver_name)
                .with_for_update()
                .first()
            )

            if driver:
                driver.status = "AVAILABLE"

        db.commit()
        db.refresh(ride)

        # Publish status update event
        publish_ride_event({
            "event": "RIDE_STATUS_UPDATED",
            "ride_id": ride.ride_id,
            "status": ride.status
        })

        return ride

    except Exception:
        db.rollback()
        raise
