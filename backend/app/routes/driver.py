from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
 
from ..database import get_db
from ..models import Driver
from ..schemas import DriverCreate
 
 
router = APIRouter(
    prefix="/drivers",
    tags=["Drivers"]
)
 
 
# Register a new driver
@router.post("/")
def register_driver(
    driver_data: DriverCreate,
    db: Session = Depends(get_db)
):
 
    driver = Driver(
        driver_name=driver_data.driver_name,
        area=driver_data.area,
        latitude=driver_data.latitude,
        longitude=driver_data.longitude,
        status="AVAILABLE"
    )
 
    db.add(driver)
    db.commit()
    db.refresh(driver)
 
    return {
        "message": "Driver registered successfully",
        "driver_id": driver.id,
        "driver_name": driver.driver_name,
        "status": driver.status
    }
 
 
# Get all drivers
@router.get("/")
def get_drivers(
    db: Session = Depends(get_db)
):
 
    drivers = db.query(Driver).all()
 
    return drivers
 
 
# Update driver location
@router.patch("/{driver_id}/location")
def update_driver_location(
    driver_id: int,
    latitude: float,
    longitude: float,
    db: Session = Depends(get_db)
):
 
    driver = (
        db.query(Driver)
        .filter(Driver.id == driver_id)
        .first()
    )
 
    if not driver:
        raise HTTPException(
            status_code=404,
            detail="Driver not found"
        )
 
    driver.latitude = latitude
    driver.longitude = longitude
 
    db.commit()
    db.refresh(driver)
 
    return {
        "message": "Driver location updated",
        "driver_id": driver.id,
        "latitude": driver.latitude,
        "longitude": driver.longitude
    }
 
 
# Update driver status
@router.patch("/{driver_id}/status")
def update_driver_status(
    driver_id: int,
    status: str,
    db: Session = Depends(get_db)
):
 
    allowed_statuses = [
        "AVAILABLE",
        "BUSY",
        "OFFLINE"
    ]
 
    if status not in allowed_statuses:
        raise HTTPException(
            status_code=400,
            detail="Invalid driver status"
        )
 
    driver = (
        db.query(Driver)
        .filter(Driver.id == driver_id)
        .first()
    )
 
    if not driver:
        raise HTTPException(
            status_code=404,
            detail="Driver not found"
        )
 
    driver.status = status
 
    db.commit()
    db.refresh(driver)
 
    return {
        "message": "Driver status updated",
        "driver_id": driver.id,
        "status": driver.status
    }
 
