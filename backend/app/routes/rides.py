
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import Ride
from ..schemas import RideCreate, RideStatusUpdate

from ..services.ride_service import (
    create_ride,
    update_ride_status
)


router = APIRouter(
    prefix="/rides",
    tags=["Rides"]
)


# Book a new ride
@router.post("/book")
def book_ride(
    ride_data: RideCreate,
    db: Session = Depends(get_db)
):

    try:
        ride = create_ride(db, ride_data)

        return {
            "message": "Ride booking successful",
            "ride_id": ride.ride_id,
            "passenger": ride.passenger_name,
            "driver": ride.driver_name,
            "status": ride.status
        }

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )


# Get all rides
@router.get("/")
def get_all_rides(
    db: Session = Depends(get_db)
):

    return (
        db.query(Ride)
        .order_by(Ride.id.desc())
        .all()
    )


# Get ride by ID
@router.get("/{ride_id}")
def get_ride(
    ride_id: str,
    db: Session = Depends(get_db)
):

    ride = (
        db.query(Ride)
        .filter(Ride.ride_id == ride_id)
        .first()
    )

    if not ride:
        raise HTTPException(
            status_code=404,
            detail="Ride not found"
        )

    return ride


# Update ride status
@router.patch("/{ride_id}/status")
def change_ride_status(
    ride_id: str,
    status_data: RideStatusUpdate,
    db: Session = Depends(get_db)
):

    allowed_statuses = [
        "ASSIGNED",
        "STARTED",
        "COMPLETED",
        "CANCELLED"
    ]

    if status_data.status not in allowed_statuses:
        raise HTTPException(
            status_code=400,
            detail="Invalid ride status"
        )

    try:
        ride = update_ride_status(
            db,
            ride_id,
            status_data.status
        )

    except ValueError as error:
        raise HTTPException(
            status_code=400,
            detail=str(error)
        )

    if not ride:
        raise HTTPException(
            status_code=404,
            detail="Ride not found"
        )

    return {
        "message": "Ride status updated successfully",
        "ride_id": ride.ride_id,
        "status": ride.status
    }
