import asyncio
import json
import logging
import time as _time
from datetime import datetime
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession

from api.config import settings
from api.models.entities import Order, Delivery, DeliveryEvent, ProcessedEvent, OrderStatus, Driver, DriverStatus
from api.utils.outbox import OUTBOX_STATUS_PUBLISHED, build_outbox_event
from api.utils.redis_client import RedisClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [DISPATCH] %(levelname)s - %(message)s")
logger = logging.getLogger("logistream.dispatch")

engine = create_async_engine(settings.DATABASE_URL, echo=False)
AsyncSessionLocal = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
redis_client = RedisClient()


async def process_order_created(event_data: dict, db: AsyncSession, producer: AIOKafkaProducer):
    event_id = event_data.get("event_id")
    order_id = event_data.get("order_id")
    payload = event_data.get("payload", {})

    existing = await db.execute(select(ProcessedEvent).filter(ProcessedEvent.event_id == event_id))
    if existing.scalars().first():
        logger.warning("Event %s already processed; skipping duplicate", event_id)
        return

    result = await db.execute(select(Order).filter(Order.id == order_id).with_for_update())
    order = result.scalars().first()
    if not order or order.status != OrderStatus.CREATED:
        logger.info("Order %s not eligible for dispatch", order_id)
        return

    pickup_lat = payload.get("pickup_lat", order.pickup_lat)
    pickup_lng = payload.get("pickup_lng", order.pickup_lng)
    candidate_id = await redis_client.find_nearest_driver(pickup_lat, pickup_lng, radius_km=50.0)

    # Always validate the Redis candidate against the authoritative database state.
    driver = None
    if candidate_id:
        driver_result = await db.execute(
            select(Driver)
            .where(Driver.id == candidate_id, Driver.status == DriverStatus.AVAILABLE)
            .with_for_update(skip_locked=True)
        )
        driver = driver_result.scalars().first()

    # Redis may be empty/stale. Fall back only to an AVAILABLE database row.
    if driver is None:
        driver_result = await db.execute(
            select(Driver)
            .where(
                Driver.status == DriverStatus.AVAILABLE,
                Driver.current_lat.is_not(None),
                Driver.current_lng.is_not(None),
            )
            .order_by(Driver.last_ping.desc())
            .with_for_update(skip_locked=True)
            .limit(1)
        )
        driver = driver_result.scalars().first()

    if driver is None:
        raise NoDriverAvailable(f"No available driver for order {order_id}")

    driver.status = DriverStatus.BUSY
    order.status = OrderStatus.ASSIGNED
    db.add(Delivery(order_id=order.id, driver_id=driver.id))
    db.add(DeliveryEvent(
        order_id=order.id,
        event_type="DriverAssigned",
        payload=json.dumps({"driver_id": driver.id}),
    ))
    db.add(ProcessedEvent(event_id=event_id, event_type="OrderCreated", order_id=order_id))

    outbox_event = build_outbox_event(
        topic=settings.KAFKA_DELIVERY_EVENTS_TOPIC,
        event_type="DriverAssigned",
        order_id=order_id,
        event_id=f"assign-{event_id}",
        payload={
            "order_id": order_id,
            "driver_id": driver.id,
            "pickup": [order.pickup_lat, order.pickup_lng],
            "delivery": [order.delivery_lat, order.delivery_lng],
        },
    )
    db.add(outbox_event)
    await db.commit()

    # Redis is a cache/index; PostgreSQL remains the source of truth.
    await redis_client.set_driver_busy(driver.id)
    try:
        await producer.send_and_wait(
            settings.KAFKA_DELIVERY_EVENTS_TOPIC,
            key=order_id.encode("utf-8"),
            value=outbox_event.payload.encode("utf-8"),
        )
        outbox_event.status = OUTBOX_STATUS_PUBLISHED
        outbox_event.published_at = datetime.utcnow()
        await db.commit()
    except Exception as exc:
        logger.warning("Immediate DriverAssigned publish failed for %s; outbox relay will retry: %s", order_id, exc)


MAX_RETRIES = 3
BASE_DELAY_SECONDS = 2


class NoDriverAvailable(Exception):
    pass


async def route_failure(event_data: dict, producer: AIOKafkaProducer, error: Exception):
    order_id = str(event_data.get("order_id", "unknown"))
    attempt = int(event_data.get("retry_count", 0)) + 1
    event_data["retry_count"] = attempt
    event_data["last_error"] = str(error)

    if attempt > MAX_RETRIES:
        topic = settings.KAFKA_ORDER_DLQ_TOPIC
        logger.error("Order %s exhausted retries; routing to DLQ: %s", order_id, error)
    else:
        delay = BASE_DELAY_SECONDS ** attempt
        event_data["not_before"] = _time.time() + delay
        topic = settings.KAFKA_ORDER_RETRY_TOPIC
        logger.warning("Order %s attempt %s/%s failed; retrying in %ss: %s", order_id, attempt, MAX_RETRIES, delay, error)

    await producer.send_and_wait(topic, key=order_id.encode("utf-8"), value=json.dumps(event_data).encode("utf-8"))


async def consume_loop(consumer: AIOKafkaConsumer, producer: AIOKafkaProducer, name: str):
    async for msg in consumer:
        try:
            event_data = json.loads(msg.value.decode("utf-8"))
        except Exception as exc:
            logger.error("[%s] Unreadable message, routing to DLQ: %s", name, exc)
            await producer.send_and_wait(settings.KAFKA_ORDER_DLQ_TOPIC, key=msg.key, value=msg.value)
            await consumer.commit()
            continue

        try:
            wait = float(event_data.get("not_before", 0)) - _time.time()
            if wait > 0:
                await asyncio.sleep(min(wait, 60))
            if event_data.get("event_type") == "OrderCreated":
                async with AsyncSessionLocal() as db:
                    await process_order_created(event_data, db, producer)
        except Exception as exc:
            await route_failure(event_data, producer, exc)

        await consumer.commit()


async def run_dispatch_consumer():
    logger.info("Starting Dispatch Service consumer loops...")
    await redis_client.connect()
    consumer = AIOKafkaConsumer(
        settings.KAFKA_ORDER_EVENTS_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP_DISPATCH,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    retry_consumer = AIOKafkaConsumer(
        settings.KAFKA_ORDER_RETRY_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"{settings.KAFKA_CONSUMER_GROUP_DISPATCH}-retry",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)

    while True:
        try:
            await consumer.start()
            await retry_consumer.start()
            await producer.start()
            logger.info("Connected to Kafka. Listening for OrderCreated events...")
            break
        except Exception as exc:
            logger.warning("Waiting for Kafka broker (%s). Retrying in 5 seconds...", exc)
            await asyncio.sleep(5)

    try:
        await asyncio.gather(
            consume_loop(consumer, producer, "orders"),
            consume_loop(retry_consumer, producer, "retry"),
        )
    finally:
        await consumer.stop()
        await retry_consumer.stop()
        await producer.stop()
        await redis_client.disconnect()


if __name__ == "__main__":
    asyncio.run(run_dispatch_consumer())
