from fastapi import FastAPI

 

from .database import Base, engine

from . import models

 

from .routes import passenger, driver, rides

 

app = FastAPI(

    title="RideFlow API",

    description="Real-Time Ride Booking and Fleet Monitoring System",

    version="1.0.0"

)

 

@app.on_event("startup")

def startup():

    # Create database tables

    Base.metadata.create_all(bind=engine)

 

# Register API routes

app.include_router(passenger.router)

app.include_router(driver.router)

app.include_router(rides.router)

 

@app.get("/")

def home():

    return {

        "project": "RideFlow",

        "message": "Real-Time Ride Booking API is running",

        "status": "success"

    }

 

@app.get("/health")

def health():

    return {

        "status": "healthy"

    }