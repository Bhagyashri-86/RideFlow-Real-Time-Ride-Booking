
import os
from dotenv import load_dotenv

# Load environment variables from .env
load_dotenv()

# Application settings
APP_NAME = "RideFlow"
APP_VERSION = "1.0.0"

# Database configuration
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "sqlite:///./rideflow.db"
)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

RIDE_EVENTS_TOPIC = os.getenv(
    "RIDE_EVENTS_TOPIC",
    "ride-events"
)

ANALYTICS_TOPIC = os.getenv(
    "ANALYTICS_TOPIC",
    "ride_analytics"
)

# API configuration
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))
