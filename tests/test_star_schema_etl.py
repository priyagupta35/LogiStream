from datetime import date
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from warehouse.kafka_etl import ingest_kafka_events, normalize_sync_db_url
from warehouse.models import DimDate, DimDriver, EtlIngestedEvent, FactDelivery, WarehouseBase


def _make_memory_session():
    engine = create_engine("sqlite:///:memory:", echo=False)
    WarehouseBase.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    return engine, SessionLocal


def _sample_lifecycle_events():
    return [
        {
            "event_id": "evt-1",
            "event_type": "OrderCreated",
            "order_id": "ord-100",
            "occurred_at": "2026-12-21T10:00:00",
            "payload": {
                "order_id": "ord-100",
                "customer_id": "cust-1",
                "pickup_lat": 22.5726,
                "pickup_lng": 88.3639,
                "delivery_lat": 22.5950,
                "delivery_lng": 88.4000,
                "package_weight_kg": 4.5,
            },
        },
        {
            "event_id": "evt-2",
            "event_type": "DriverAssigned",
            "order_id": "ord-100",
            "occurred_at": "2026-12-21T10:00:20",
            "payload": {
                "order_id": "ord-100",
                "driver_id": "drv-1",
                "pickup": [22.5726, 88.3639],
                "delivery": [22.5950, 88.4000],
            },
        },
        {
            "event_id": "evt-3",
            "event_type": "OrderPickedUp",
            "order_id": "ord-100",
            "occurred_at": "2026-12-21T10:03:20",
            "payload": {"order_id": "ord-100", "driver_id": "drv-1"},
        },
        {
            "event_id": "evt-4",
            "event_type": "OrderDelivered",
            "order_id": "ord-100",
            "occurred_at": "2026-12-21T10:10:00",
            "payload": {"order_id": "ord-100", "driver_id": "drv-1"},
        },
    ]


def test_star_schema_load_and_idempotent_rerun():
    engine, SessionLocal = _make_memory_session()
    driver_lookup = {
        "drv-1": {"driver_name": "Fleet Driver Rahul", "vehicle_type": "Electric Van", "current_status": "AVAILABLE"}
    }
    events = _sample_lifecycle_events()

    try:
        with SessionLocal() as db:
            stats1 = ingest_kafka_events(events, db, driver_lookup=driver_lookup)
            assert stats1 == {"processed": 4, "skipped_duplicate": 0, "skipped_invalid": 0}

        # Re-run exact same Kafka batch: must skip all duplicates and create 0 duplicate rows
        with SessionLocal() as db:
            stats2 = ingest_kafka_events(events, db, driver_lookup=driver_lookup)
            assert stats2 == {"processed": 0, "skipped_duplicate": 4, "skipped_invalid": 0}

        with SessionLocal() as db:
            assert db.scalar(select(func.count(FactDelivery.delivery_key))) == 1
            assert db.scalar(select(func.count(DimDriver.driver_key))) == 1
            assert db.scalar(select(func.count(DimDate.date_key))) == 1
            assert db.scalar(select(func.count(EtlIngestedEvent.event_id))) == 4

            fact = db.execute(select(FactDelivery)).scalars().first()
            assert fact.order_id == "ord-100"
            assert fact.date_key == 20261221
            assert fact.current_status == "DELIVERED"
            assert fact.is_delivered is True
            assert fact.is_failed is False
            assert fact.dispatch_seconds == 20.0
            assert fact.pickup_seconds == 180.0
            assert fact.transit_seconds == 400.0
            assert fact.delivery_duration_seconds == 600.0
            assert fact.sla_met_15m is True
            assert fact.event_count == 4
            assert fact.route_distance_km > 4.0

            dim_date = db.get(DimDate, 20261221)
            assert dim_date.full_date == date(2026, 12, 21)
            assert dim_date.year == 2026
            assert dim_date.quarter == 4
            assert dim_date.day_name == "Monday"
            assert dim_date.is_weekend is False

            dim_driver = db.execute(select(DimDriver)).scalars().first()
            assert dim_driver.driver_id == "drv-1"
            assert dim_driver.driver_name == "Fleet Driver Rahul"
            assert dim_driver.vehicle_type == "Electric Van"
    finally:
        engine.dispose()


def test_out_of_order_events_converge_without_duplicates():
    engine, SessionLocal = _make_memory_session()
    events = _sample_lifecycle_events()
    reversed_events = list(reversed(events))

    try:
        with SessionLocal() as db:
            stats = ingest_kafka_events(reversed_events, db, driver_lookup={})
            assert stats["processed"] == 4

        with SessionLocal() as db:
            assert db.scalar(select(func.count(FactDelivery.delivery_key))) == 1
            fact = db.execute(select(FactDelivery)).scalars().first()
            assert fact.current_status == "DELIVERED"
            assert fact.date_key == 20261221
            assert fact.delivery_duration_seconds == 600.0
    finally:
        engine.dispose()


def test_failed_cancelled_and_invalid_events():
    engine, SessionLocal = _make_memory_session()
    events = [
        {
            "event_id": "evt-c1",
            "event_type": "OrderCreated",
            "order_id": "ord-cancel",
            "occurred_at": "2026-12-20T09:00:00",
            "payload": {"order_id": "ord-cancel", "package_weight_kg": 1.5},
        },
        {
            "event_id": "evt-c2",
            "event_type": "OrderCancelled",
            "order_id": "ord-cancel",
            "occurred_at": "2026-12-20T09:05:00",
            "payload": {"order_id": "ord-cancel"},
        },
        {
            "event_id": "evt-f1",
            "event_type": "OrderCreated",
            "order_id": "ord-fail",
            "occurred_at": "2026-12-20T11:00:00",
            "payload": {"order_id": "ord-fail", "package_weight_kg": 2.0},
        },
        {
            "event_id": "evt-f2",
            "event_type": "OrderFailed",
            "order_id": "ord-fail",
            "occurred_at": "2026-12-20T11:15:00",
            "payload": {"order_id": "ord-fail", "driver_id": "drv-2"},
        },
        {"event_type": "OrderCreated", "order_id": "missing-id"},  # invalid
    ]

    try:
        with SessionLocal() as db:
            stats = ingest_kafka_events(events, db, driver_lookup={})
            assert stats == {"processed": 4, "skipped_duplicate": 0, "skipped_invalid": 1}

            cancel_fact = db.execute(select(FactDelivery).filter_by(order_id="ord-cancel")).scalars().first()
            assert cancel_fact.is_cancelled is True
            assert cancel_fact.is_delivered is False

            fail_fact = db.execute(select(FactDelivery).filter_by(order_id="ord-fail")).scalars().first()
            assert fail_fact.is_failed is True
            assert fail_fact.driver_key is not None

            sun = db.get(DimDate, 20261220)
            assert sun.day_name == "Sunday"
            assert sun.is_weekend is True
    finally:
        engine.dispose()


def test_normalize_sync_db_url_uses_psycopg2():
    assert normalize_sync_db_url("postgresql://u:p@h:5432/db") == "postgresql+psycopg2://u:p@h:5432/db"
    assert normalize_sync_db_url("postgresql+asyncpg://u:p@h:5432/db") == "postgresql+psycopg2://u:p@h:5432/db"
    assert normalize_sync_db_url("sqlite:///:memory:") == "sqlite:///:memory:"
