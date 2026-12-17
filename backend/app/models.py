
from sqlalchemy import (
    Column,
    Integer,
    String,
    Float,
    DateTime,
    func
)

from .database import Base


class Passenger(Base):
    __tablename__ = "passengers"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String(100))
    phone = Column(String(20))


class Driver(Base):
    __tablename__ = "drivers"

    id = Column(Integer, primary_key=True, index=True)
    driver_name = Column(String(100))
    area = Column(String(100))
    latitude = Column(Float)
    longitude = Column(Float)
    status = Column(String(30), default="AVAILABLE")


class Ride(Base):
    __tablename__ = "rides"

    id = Column(Integer, primary_key=True, index=True)
    ride_id = Column(String(50), unique=True, index=True)
    passenger_name = Column(String(100))
    pickup_area = Column(String(100))
    drop_area = Column(String(100))
    pickup_lat = Column(Float)
    pickup_long = Column(Float)
    driver_name = Column(String(100), nullable=True)
    status = Column(String(30), default="ASSIGNED")

    created_at = Column(
        DateTime(timezone=True),
        server_default=func.now()
    )


class AreaMetric(Base):
    __tablename__ = "area_metrics"

    id = Column(Integer, primary_key=True, index=True)
    area = Column(String(100))
    request_count = Column(Integer, default=0)
    window_start = Column(String(100))

    created_at = Column(
        DateTime(timezone=True),
        server_default=func.now()
    )
