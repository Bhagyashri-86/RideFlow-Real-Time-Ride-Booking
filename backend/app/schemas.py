
from pydantic import BaseModel, Field


# Passenger Schema
class PassengerCreate(BaseModel):
    name: str = Field(min_length=2)
    phone: str


# Driver Schema
class DriverCreate(BaseModel):
    driver_name: str
    area: str
    latitude: float
    longitude: float


# Ride Schema
class RideCreate(BaseModel):
    passenger_name: str
    pickup_area: str
    pickup_lat: float
    pickup_lon: float
    drop_area: str


# Ride Status Update Schema
class RideStatusUpdate(BaseModel):
    status: str
