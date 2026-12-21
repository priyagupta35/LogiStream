import json
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from api.database import Base, get_db
from api.main import app
from api.models.entities import Delivery, DeliveryEvent, Driver, DriverStatus, Order, OrderStatus, OutboxEvent, ProcessedEvent, User, UserRole
from api.routers import orders as orders_router
from api.security import get_current_user
from api.utils.kafka_producer import EventProducer
from api.utils.outbox import (
    OUTBOX_STATUS_FAILED,
    OUTBOX_STATUS_PENDING,
    OUTBOX_STATUS_PUBLISHED,
    build_outbox_event,
    publish_pending_outbox_events,
)
from services.dispatch import main as dispatch_main


async def _setup_test_db():
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

    async with session_factory() as db:
        user = User(
            id="cust-test-1",
            email="outbox-test@logistream.com",
            hashed_password="hashed-password",
            full_name="Outbox Test User",
            role=UserRole.CUSTOMER,
            is_active=True,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)

    return engine, session_factory, user


@pytest.mark.asyncio
async def test_create_order_persists_outbox_when_kafka_is_unavailable(monkeypatch):
    engine, session_factory, user = await _setup_test_db()

    failing_producer = AsyncMock()
    failing_producer.publish_envelope.side_effect = ConnectionError("Kafka broker down")
    monkeypatch.setattr(orders_router, "producer", failing_producer)

    async def override_get_db():
        async with session_factory() as session:
            yield session

    async def override_get_current_user():
        return user

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_user] = override_get_current_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/v1/orders",
                json={
                    "pickup_address": "Central Hub",
                    "pickup_lat": 22.5726,
                    "pickup_lng": 88.3639,
                    "delivery_address": "Northside",
                    "delivery_lat": 22.5950,
                    "delivery_lng": 88.4000,
                    "package_weight_kg": 3.0,
                },
            )
        assert resp.status_code == 201
        order_id = resp.json()["id"]

        async with session_factory() as db:
            order = (await db.execute(select(Order).filter(Order.id == order_id))).scalars().first()
            assert order is not None
            assert order.status == OrderStatus.CREATED

            outbox = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == order_id))
            ).scalars().first()
            assert outbox is not None
            assert outbox.event_type == "OrderCreated"
            assert outbox.topic == "orders.events"
            assert outbox.status == OUTBOX_STATUS_PENDING
            assert outbox.retry_count == 1
            assert "Kafka broker down" in (outbox.last_error or "")

            envelope = json.loads(outbox.payload)
            assert envelope["event_id"] == outbox.event_id
            assert envelope["order_id"] == order_id
            assert envelope["event_type"] == "OrderCreated"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_outbox_relay_publishes_pending_event_without_losing_or_duplicating():
    engine, session_factory, _ = await _setup_test_db()
    try:
        async with session_factory() as db:
            outbox = build_outbox_event(
                topic="orders.events",
                event_type="OrderCreated",
                order_id="ord-relay-1",
                payload={"order_id": "ord-relay-1", "package_weight_kg": 2.0},
            )
            outbox.retry_count = 1
            outbox.next_retry_at = datetime.utcnow() - timedelta(seconds=1)
            original_event_id = outbox.event_id
            db.add(outbox)
            await db.commit()

        working_producer = AsyncMock()
        published = await publish_pending_outbox_events(session_factory, working_producer)
        assert published == 1
        working_producer.publish_envelope.assert_awaited_once()
        call_kwargs = working_producer.publish_envelope.await_args.kwargs
        assert call_kwargs["topic"] == "orders.events"
        assert call_kwargs["key"] == "ord-relay-1"
        assert call_kwargs["envelope_dict"]["event_id"] == original_event_id

        # Second relay run must not republish already PUBLISHED events
        published_again = await publish_pending_outbox_events(session_factory, working_producer)
        assert published_again == 0
        assert working_producer.publish_envelope.await_count == 1

        async with session_factory() as db:
            row = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == "ord-relay-1"))
            ).scalars().first()
            assert row.status == OUTBOX_STATUS_PUBLISHED
            assert row.published_at is not None
            assert row.last_error is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cancel_order_saves_outbox_atomically_when_kafka_down(monkeypatch):
    engine, session_factory, user = await _setup_test_db()

    failing_producer = AsyncMock()
    failing_producer.publish_envelope.side_effect = ConnectionError("Broker unreachable")
    monkeypatch.setattr(orders_router, "producer", failing_producer)

    async def override_get_db():
        async with session_factory() as session:
            yield session

    async def override_get_current_user():
        return user

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_user] = override_get_current_user

    try:
        async with session_factory() as db:
            order = Order(
                id="ord-cancel-1",
                customer_id=user.id,
                pickup_address="Hub A",
                pickup_lat=22.57,
                pickup_lng=88.36,
                delivery_address="Drop B",
                delivery_lat=22.59,
                delivery_lng=88.40,
                status=OrderStatus.CREATED,
            )
            db.add(order)
            await db.commit()

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post("/api/v1/orders/ord-cancel-1/cancel")
        assert resp.status_code == 200
        assert resp.json()["status"] == "CANCELLED"

        async with session_factory() as db:
            outbox = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == "ord-cancel-1"))
            ).scalars().first()
            assert outbox is not None
            assert outbox.event_type == "OrderCancelled"
            assert outbox.status == OUTBOX_STATUS_PENDING
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_order_and_outbox_rollback_together_on_db_failure():
    engine, session_factory, user = await _setup_test_db()
    try:
        async with session_factory() as db:
            order = Order(
                id="ord-rollback-1",
                customer_id=user.id,
                pickup_address="Hub A",
                pickup_lat=22.57,
                pickup_lng=88.36,
                delivery_address="Drop B",
                delivery_lat=22.59,
                delivery_lng=88.40,
                status=OrderStatus.CREATED,
            )
            outbox = build_outbox_event(
                topic="orders.events",
                event_type="OrderCreated",
                order_id="ord-rollback-1",
                payload={"order_id": "ord-rollback-1"},
            )
            # Force an integrity error in the same transaction (null event_type on DeliveryEvent)
            bad_audit = DeliveryEvent(order_id="ord-rollback-1", event_type=None)
            db.add_all([order, outbox, bad_audit])
            with pytest.raises(Exception):
                await db.commit()
            await db.rollback()

        async with session_factory() as db:
            assert (await db.execute(select(Order).filter(Order.id == "ord-rollback-1"))).scalars().first() is None
            assert (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == "ord-rollback-1"))
            ).scalars().first() is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_outbox_marks_failed_after_max_retries():
    engine, session_factory, _ = await _setup_test_db()
    try:
        async with session_factory() as db:
            outbox = build_outbox_event(
                topic="orders.events",
                event_type="OrderCreated",
                order_id="ord-fail-1",
                payload={"order_id": "ord-fail-1"},
            )
            db.add(outbox)
            await db.commit()

        failing_producer = AsyncMock()
        failing_producer.publish_envelope.side_effect = RuntimeError("Timeout")

        assert await publish_pending_outbox_events(session_factory, failing_producer, max_retries=2) == 0

        # Make retry immediately due for second attempt
        async with session_factory() as db:
            row = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == "ord-fail-1"))
            ).scalars().first()
            assert row.status == OUTBOX_STATUS_PENDING
            assert row.retry_count == 1
            row.next_retry_at = datetime.utcnow() - timedelta(seconds=1)
            await db.commit()

        assert await publish_pending_outbox_events(session_factory, failing_producer, max_retries=2) == 0

        async with session_factory() as db:
            row = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.aggregate_id == "ord-fail-1"))
            ).scalars().first()
            assert row.status == OUTBOX_STATUS_FAILED
            assert row.retry_count == 2
            assert "Timeout" in (row.last_error or "")
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_event_producer_raises_when_kafka_unavailable():
    ep = EventProducer()
    ep._is_connected = False
    ep._producer = None

    async def fail_start():
        ep._is_connected = False

    ep.start = fail_start  # type: ignore[method-assign]
    with pytest.raises(ConnectionError):
        await ep.emit_event(
            topic="orders.events",
            event_type="OrderCreated",
            order_id="ord-err-1",
            payload={"order_id": "ord-err-1"},
        )


@pytest.mark.asyncio
async def test_dispatch_persists_driver_assigned_outbox_when_kafka_send_fails(monkeypatch):
    engine, session_factory, user = await _setup_test_db()

    fake_redis = AsyncMock()
    fake_redis.find_nearest_driver.return_value = "drv-test-1"
    fake_redis.set_driver_busy.return_value = None
    monkeypatch.setattr(dispatch_main, "redis_client", fake_redis)

    failing_producer = AsyncMock()
    failing_producer.send_and_wait.side_effect = ConnectionError("Kafka delivery topic down")

    try:
        async with session_factory() as db:
            drv_user = User(
                id="drv-user-1",
                email="driver-outbox@logistream.com",
                hashed_password="pw",
                full_name="Driver One",
                role=UserRole.DRIVER,
            )
            driver = Driver(id="drv-test-1", user_id="drv-user-1", status=DriverStatus.AVAILABLE)
            order = Order(
                id="ord-disp-1",
                customer_id=user.id,
                pickup_address="Hub",
                pickup_lat=22.57,
                pickup_lng=88.36,
                delivery_address="Drop",
                delivery_lat=22.59,
                delivery_lng=88.40,
                status=OrderStatus.CREATED,
            )
            db.add_all([drv_user, driver, order])
            await db.commit()

        async with session_factory() as db:
            await dispatch_main.process_order_created(
                {
                    "event_id": "evt-disp-1",
                    "event_type": "OrderCreated",
                    "order_id": "ord-disp-1",
                    "payload": {"pickup_lat": 22.57, "pickup_lng": 88.36},
                },
                db,
                failing_producer,
            )

        async with session_factory() as db:
            order = (await db.execute(select(Order).filter(Order.id == "ord-disp-1"))).scalars().first()
            assert order.status == OrderStatus.ASSIGNED
            proc = (
                await db.execute(select(ProcessedEvent).filter(ProcessedEvent.event_id == "evt-disp-1"))
            ).scalars().first()
            assert proc is not None
            outbox = (
                await db.execute(select(OutboxEvent).filter(OutboxEvent.event_id == "assign-evt-disp-1"))
            ).scalars().first()
            assert outbox is not None
            assert outbox.topic == "delivery.events"
            assert outbox.event_type == "DriverAssigned"
            assert outbox.status == OUTBOX_STATUS_PENDING
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_event_producer_initializes_aiokafka_with_valid_kwargs(monkeypatch):
    from api.utils import kafka_producer as kp_mod

    started = AsyncMock()
    monkeypatch.setattr(kp_mod.AIOKafkaProducer, "start", started)

    ep = EventProducer()
    await ep.start()
    assert ep._is_connected is True
    assert ep._producer is not None
    started.assert_awaited_once()
