import asyncio
import logging
from datetime import datetime
from aiokafka import AIOKafkaProducer
from sqlalchemy import select
from sqlalchemy.orm import selectinload
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession

from api.config import settings
from api.models.entities import Order, Delivery, DeliveryEvent, Driver, OrderStatus, DriverStatus
from api.utils.outbox import build_outbox_event
from api.utils.redis_client import RedisClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SIMULATOR] %(levelname)s - %(message)s")
logger = logging.getLogger("logistream.simulator")

engine = create_async_engine(settings.DATABASE_URL, echo=False)
AsyncSessionLocal = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
redis_client = RedisClient()


def interpolate(p1: float, p2: float, step: float = 0.25) -> float:
    """Simulates physical progress between coordinates."""
    diff = p2 - p1
    if abs(diff) < 0.001:
        return p2
    return p1 + (diff * step)


def emit_event(db: AsyncSession, event_type: str, order_id: str, driver_id: str):
    """Persist lifecycle events to the transactional outbox with the state change."""
    db.add(build_outbox_event(
        topic=settings.KAFKA_DELIVERY_EVENTS_TOPIC,
        event_type=event_type,
        order_id=order_id,
        event_id=f"sim-{order_id}-{event_type}",
        payload={"order_id": order_id, "driver_id": driver_id},
    ))


async def simulate_active_deliveries(producer: AIOKafkaProducer):
    async with AsyncSessionLocal() as db:
        query = select(Order).options(
            selectinload(Order.delivery).selectinload(Delivery.driver)
        ).filter(Order.status.in_([
            OrderStatus.ASSIGNED, OrderStatus.PICKED_UP,
            OrderStatus.IN_TRANSIT, OrderStatus.OUT_FOR_DELIVERY,
        ])).with_for_update(skip_locked=True)

        result = await db.execute(query)
        active_orders = result.scalars().all()

        for order in active_orders:
            if not order.delivery or not order.delivery.driver:
                continue
            driver = order.delivery.driver
            if driver.current_lat is None or driver.current_lng is None:
                driver.current_lat = order.pickup_lat + 0.015
                driver.current_lng = order.pickup_lng + 0.015

            if order.status == OrderStatus.ASSIGNED:
                target_lat, target_lng = order.pickup_lat, order.pickup_lng
                driver.current_lat = interpolate(driver.current_lat, target_lat, 0.35)
                driver.current_lng = interpolate(driver.current_lng, target_lng, 0.35)
                if abs(driver.current_lat - target_lat) < 0.002 and abs(driver.current_lng - target_lng) < 0.002:
                    order.status = OrderStatus.PICKED_UP
                    order.delivery.picked_up_at = datetime.utcnow()
                    db.add(DeliveryEvent(order_id=order.id, event_type="OrderPickedUp"))
                    emit_event(db, "OrderPickedUp", order.id, driver.id)

            elif order.status == OrderStatus.PICKED_UP:
                order.status = OrderStatus.IN_TRANSIT
                db.add(DeliveryEvent(order_id=order.id, event_type="InTransit"))
                emit_event(db, "InTransit", order.id, driver.id)

            elif order.status in [OrderStatus.IN_TRANSIT, OrderStatus.OUT_FOR_DELIVERY]:
                target_lat, target_lng = order.delivery_lat, order.delivery_lng
                driver.current_lat = interpolate(driver.current_lat, target_lat, 0.3)
                driver.current_lng = interpolate(driver.current_lng, target_lng, 0.3)
                if order.status == OrderStatus.IN_TRANSIT and abs(driver.current_lat - target_lat) < 0.01:
                    order.status = OrderStatus.OUT_FOR_DELIVERY
                    db.add(DeliveryEvent(order_id=order.id, event_type="OutForDelivery"))
                    emit_event(db, "OutForDelivery", order.id, driver.id)
                if abs(driver.current_lat - target_lat) < 0.002 and abs(driver.current_lng - target_lng) < 0.002:
                    order.status = OrderStatus.DELIVERED
                    order.delivery.delivered_at = datetime.utcnow()
                    driver.status = DriverStatus.AVAILABLE
                    db.add(DeliveryEvent(order_id=order.id, event_type="OrderDelivered"))
                    emit_event(db, "OrderDelivered", order.id, driver.id)

            driver.last_ping = datetime.utcnow()
            await redis_client.update_driver_location(
                driver.id, driver.current_lat, driver.current_lng, status=driver.status.value
            )

        # Business state, audit rows, and Kafka outbox events commit atomically.
        await db.commit()

    # Refresh availability in Redis only after the database transaction commits.
    # This avoids exposing a driver as AVAILABLE if the delivery commit fails.
    for order in active_orders:
        if order.status == OrderStatus.DELIVERED and order.delivery and order.delivery.driver:
            driver = order.delivery.driver
            await redis_client.set_driver_available(driver.id, driver.current_lat, driver.current_lng)


async def run_simulator():
    logger.info("Starting Driver Telemetry Simulator loop...")
    await redis_client.connect()
    producer = AIOKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)
    while True:
        try:
            await producer.start()
            logger.info("Simulator connected to Kafka.")
            break
        except Exception:
            await asyncio.sleep(5)

    try:
        while True:
            await simulate_active_deliveries(producer)
            await asyncio.sleep(3)
    finally:
        await producer.stop()
        await redis_client.disconnect()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run_simulator())
