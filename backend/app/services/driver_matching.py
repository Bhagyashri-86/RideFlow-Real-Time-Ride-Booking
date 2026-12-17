
from sqlalchemy.orm import Session
from ..models import Driver
from math import radians, sin, cos, sqrt, atan2


# Calculate distance between two locations
def calculate_distance(lat1, lon1, lat2, lon2):

    earth_radius = 6371  # kilometers

    lat1 = radians(lat1)
    lon1 = radians(lon1)
    lat2 = radians(lat2)
    lon2 = radians(lon2)

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        sin(dlat / 2) ** 2
        + cos(lat1) * cos(lat2)
        * sin(dlon / 2) ** 2
    )

    c = 2 * atan2(sqrt(a), sqrt(1 - a))

    distance = earth_radius * c

    return distance


# Find nearest available driver
def find_nearest_driver(
    db: Session,
    pickup_latitude: float,
    pickup_longitude: float
):

    drivers = (
        db.query(Driver)
        .filter(Driver.status == "AVAILABLE")
        .all()
    )

    if not drivers:
        return None

    nearest_driver = None
    minimum_distance = float("inf")

    for driver in drivers:

        distance = calculate_distance(
            pickup_latitude,
            pickup_longitude,
            driver.latitude,
            driver.longitude
        )

        if distance < minimum_distance:

            minimum_distance = distance
            nearest_driver = driver

    return nearest_driver
