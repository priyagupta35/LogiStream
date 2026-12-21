import json
import asyncio
from typing import Dict, List
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Depends, HTTPException
from jose import JWTError, jwt
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import selectinload

from api.config import settings
from api.database import get_db, AsyncSessionLocal
from api.models.entities import Order, User, UserRole, Driver
from api.security import get_current_user

router = APIRouter(prefix="/tracking", tags=["Live Tracking & Telemetry"])


class ConnectionManager:
    """Manages active WebSocket subscribers per order_id."""
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}

    async def connect(self, order_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.setdefault(order_id, []).append(websocket)

    def disconnect(self, order_id: str, websocket: WebSocket):
        connections = self.active_connections.get(order_id, [])
        if websocket in connections:
            connections.remove(websocket)
        if not connections:
            self.active_connections.pop(order_id, None)


manager = ConnectionManager()


async def _user_can_access_order(db: AsyncSession, order: Order, user: User) -> bool:
    if user.role == UserRole.ADMIN or order.customer_id == user.id:
        return True
    if user.role == UserRole.DRIVER and order.delivery:
        result = await db.execute(
            select(Driver.id).where(
                Driver.id == order.delivery.driver_id,
                Driver.user_id == user.id,
            )
        )
        return result.scalar_one_or_none() is not None
    return False


async def _load_tracking_order(db: AsyncSession, order_id: str):
    result = await db.execute(
        select(Order)
        .options(selectinload(Order.delivery), selectinload(Order.events))
        .where(Order.id == order_id)
    )
    return result.scalars().first()


@router.get("/{order_id}")
async def get_tracking_snapshot(
    order_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Return tracking data only to the customer, assigned driver, or an admin."""
    order = await _load_tracking_order(db, order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    if not await _user_can_access_order(db, order, current_user):
        raise HTTPException(status_code=403, detail="Access denied to this order")

    driver_loc = None
    if order.delivery and order.delivery.driver_id:
        result = await db.execute(select(Driver).where(Driver.id == order.delivery.driver_id))
        driver = result.scalars().first()
        if driver:
            driver_loc = {
                "driver_id": driver.id,
                "lat": driver.current_lat,
                "lng": driver.current_lng,
                "last_ping": driver.last_ping.isoformat() if driver.last_ping else None,
            }

    return {
        "order_id": order.id,
        "status": order.status.value,
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng, "address": order.pickup_address},
        "delivery": {"lat": order.delivery_lat, "lng": order.delivery_lng, "address": order.delivery_address},
        "assigned_driver": driver_loc,
        "timeline": [
            {"event_type": event.event_type, "occurred_at": event.occurred_at.isoformat()}
            for event in sorted(order.events, key=lambda item: item.occurred_at)
        ],
    }


@router.websocket("/ws/{order_id}")
async def websocket_tracking(websocket: WebSocket, order_id: str):
    """Authenticated tracking stream; browsers pass the bearer token as ?token=... ."""
    token = websocket.query_params.get("token")
    if not token:
        await websocket.close(code=4401, reason="Authentication required")
        return

    try:
        payload = jwt.decode(token, settings.SECRET_KEY, algorithms=[settings.ALGORITHM])
        user_id = payload.get("sub")
        if not user_id:
            raise JWTError("Missing subject")
    except JWTError:
        await websocket.close(code=4401, reason="Invalid authentication token")
        return

    async with AsyncSessionLocal() as db:
        user_result = await db.execute(select(User).where(User.id == user_id, User.is_active.is_(True)))
        user = user_result.scalars().first()
        if not user:
            await websocket.close(code=4401, reason="User not found or inactive")
            return
        order = await _load_tracking_order(db, order_id)
        if not order:
            await websocket.close(code=4404, reason="Order not found")
            return
        if not await _user_can_access_order(db, order, user):
            await websocket.close(code=4403, reason="Access denied")
            return

    await manager.connect(order_id, websocket)
    try:
        while True:
            await asyncio.sleep(2)
            async with AsyncSessionLocal() as db:
                order = await _load_tracking_order(db, order_id)
                if not order or not await _user_can_access_order(db, order, user):
                    await websocket.close(code=4403, reason="Order access revoked")
                    break
                message = {"event": "STATUS", "order_id": order.id, "status": order.status.value}
                if order.delivery and order.delivery.driver_id:
                    result = await db.execute(select(Driver).where(Driver.id == order.delivery.driver_id))
                    driver = result.scalars().first()
                    if driver:
                        message.update({
                            "event": "TELEMETRY",
                            "driver_id": driver.id,
                            "lat": driver.current_lat,
                            "lng": driver.current_lng,
                        })
                await websocket.send_text(json.dumps(message))
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(order_id, websocket)
