from datetime import datetime
from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

from api.database import get_db
from api.models.entities import Driver, DriverStatus, User, UserRole
from api.schemas.schemas import DriverLocationUpdate, DriverStatusUpdate, DriverResponse
from api.security import get_current_user
from api.utils.redis_client import redis_client

router = APIRouter(prefix="/drivers", tags=["Driver Fleet & Telemetry"])


def _ensure_driver_access(driver: Driver, user: User):
    if user.role != UserRole.ADMIN and driver.user_id != user.id:
        raise HTTPException(status_code=403, detail="You can only update your own driver profile")


@router.post("/location", response_model=DriverResponse)
async def update_driver_location(
    loc_in: DriverLocationUpdate,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Persist driver telemetry and mirror coordinates plus availability into Redis GEO."""
    result = await db.execute(select(Driver).where(Driver.id == loc_in.driver_id))
    driver = result.scalars().first()
    if not driver:
        raise HTTPException(status_code=404, detail="Driver not found")
    _ensure_driver_access(driver, current_user)

    driver.current_lat = loc_in.latitude
    driver.current_lng = loc_in.longitude
    driver.last_ping = datetime.utcnow()
    await db.commit()
    await db.refresh(driver)

    await redis_client.update_driver_location(
        driver_id=driver.id,
        lat=loc_in.latitude,
        lng=loc_in.longitude,
        status=driver.status.value,
    )
    return driver


@router.put("/{driver_id}/status", response_model=DriverResponse)
async def update_driver_status(
    driver_id: str,
    status_in: DriverStatusUpdate,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Driver).where(Driver.id == driver_id))
    driver = result.scalars().first()
    if not driver:
        raise HTTPException(status_code=404, detail="Driver not found")
    _ensure_driver_access(driver, current_user)

    driver.status = status_in.status
    await db.commit()
    await db.refresh(driver)

    if status_in.status == DriverStatus.AVAILABLE and driver.current_lat is not None and driver.current_lng is not None:
        await redis_client.set_driver_available(driver.id, driver.current_lat, driver.current_lng)
    elif status_in.status != DriverStatus.AVAILABLE:
        await redis_client.set_driver_busy(driver.id)
    return driver


@router.get("/nearby")
async def find_nearby_drivers(
    lat: float = Query(..., ge=-90.0, le=90.0),
    lng: float = Query(..., ge=-180.0, le=180.0),
    radius_km: float = Query(25.0, ge=1.0, le=100.0),
    current_user: User = Depends(get_current_user),
):
    nearest_driver_id = await redis_client.find_nearest_driver(
        pickup_lat=lat, pickup_lng=lng, radius_km=radius_km
    )
    return {"searched_point": {"lat": lat, "lng": lng}, "radius_km": radius_km, "nearest_driver_id": nearest_driver_id}


@router.get("", response_model=List[DriverResponse])
async def list_drivers(
    status_filter: Optional[DriverStatus] = Query(None, alias="status"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    query = select(Driver)
    if current_user.role == UserRole.DRIVER:
        query = query.where(Driver.user_id == current_user.id)
    elif current_user.role != UserRole.ADMIN:
        raise HTTPException(status_code=403, detail="Fleet listing requires driver or admin access")
    if status_filter:
        query = query.where(Driver.status == status_filter)
    result = await db.execute(query)
    return result.scalars().all()
