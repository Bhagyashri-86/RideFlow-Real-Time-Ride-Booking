
import random
import time
import requests

API_URL = "http://localhost:8000"

passenger = [
    ("Akash", "900000001"),
    ("Rahul", "900000002"),
    ("Priya", "900000003"),
    ("Sneha", "900000004"),
    ("Amit", "900000005"),
    ("Neha", "900000006"),
    ("Rohit", "900000007"),
    ("Pooja", "900000008"),
    ("Karan", "900000009"),
    ("Anjali", "900000010")
]

areas = [
    "Hinjewadi",
    "Wakad",
    "Baner",
    "Aundh",
    "Pimple Saudagar",
    "Shivajinagar",
    "Kothrud",
    "Viman Nagar"
]


# Register passenger
def register_passenger(name, phone):

    response = requests.post(
        f"{API_URL}/passenger/",
        json={
            "name": name,
            "phone": phone
        },
        timeout=10
    )

    response.raise_for_status()

    return response.json()


# Book ride
def book_ride(name):

    pickup = random.choice(areas)

    drop = random.choice(
        [area for area in areas if area != pickup]
    )

    pickup_lat = 18.5204 + random.uniform(-0.04, 0.04)
    pickup_lon = 73.8567 + random.uniform(-0.04, 0.04)

    ride_data = {
        "passenger_name": name,
        "pickup_area": pickup,
        "pickup_lat": pickup_lat,
        "pickup_lon": pickup_lon,
        "drop_area": drop
    }

    response = requests.post(
        f"{API_URL}/ride/",
        json=ride_data,
        timeout=10
    )

    response.raise_for_status()

    return response.json()


# Run passenger simulator
def run_simulator():

    for name, phone in passenger:

        try:
            passenger_data = register_passenger(name, phone)

            print("Passenger Registered:", passenger_data)

            ride_data = book_ride(name)

            print("Ride Booked:", ride_data)

            print("-" * 50)

            time.sleep(2)

        except requests.exceptions.RequestException as error:

            print("API Error:", error)


if __name__ == "__main__":
    run_simulator()
