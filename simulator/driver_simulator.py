
import random
import time
import requests

API_URL = "http://localhost:8000"

drivers = [
    "Driver_A",
    "Driver_B",
    "Driver_C",
    "Driver_D",
    "Driver_E"
]

areas = [
    "Hinjewadi",
    "Wakad",
    "Baner",
    "Aundh",
    "Pimple Saudagar"
]


# Register driver
def register_driver(driver_name):

    driver_data = {
        "driver_name": driver_name,
        "area": random.choice(areas),
        "latitude": 18.5204 + random.uniform(-0.04, 0.04),
        "longitude": 73.8567 + random.uniform(-0.04, 0.04)
    }

    response = requests.post(
        f"{API_URL}/driver/",
        json=driver_data,
        timeout=10
    )

    response.raise_for_status()

    return response.json()


# Run driver simulator
def run_simulator():

    for driver in drivers:

        try:
            result = register_driver(driver)

            print("Driver Registered:", result)

            time.sleep(2)

        except requests.exceptions.RequestException as error:

            print("API Error:", error)


if __name__ == "__main__":
    run_simulator()
