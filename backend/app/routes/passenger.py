
from fastapi import APIRouter, Depends
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import Passenger
from ..schemas import PassengerCreate


router = APIRouter(
    prefix="/passengers",
    tags=["Passengers"]
)


# Register a new passenger
@router.post("/")
def register_passenger(
    passenger_data: PassengerCreate,
    db: Session = Depends(get_db)
):

    passenger = Passenger(
        name=passenger_data.name,
        phone=passenger_data.phone
    )

    db.add(passenger)
    db.commit()
    db.refresh(passenger)

    return {
        "message": "Passenger registered successfully",
        "passenger_id": passenger.id,
        "name": passenger.name,
        "phone": passenger.phone
    }


# Get all passengers
@router.get("/")
def get_passengers(
    db: Session = Depends(get_db)
):

    passengers = db.query(Passenger).all()

    return passengers
