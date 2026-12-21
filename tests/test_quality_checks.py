from datetime import datetime, timedelta
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from warehouse.kafka_etl import ingest_kafka_events
from warehouse.models import DimDate, DimDriver, EtlIngestedEvent, FactDelivery, WarehouseBase
from warehouse.quality_checks import (
    check_duplicates,
    check_invalid_status_changes,
    check_missing_fields,
    check_order_vs_event_counts,
    run_all_quality_checks,
)


def _setup_db():
    engine = create_engine("sqlite:///:memory:", echo=False)
    WarehouseBase.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    return engine, SessionLocal


def _seed_clean_order(SessionLocal):
    events = [
        {
            "event_id": "dq-1",
            "event_type": "OrderCreated",
            "order_id": "ord-clean-1",
            "occurred_at": "2026-12-21T10:00:00",
            "payload": {
                "order_id": "ord-clean-1",
                "pickup_lat": 22.57,
                "pickup_lng": 88.36,
                "delivery_lat": 22.59,
                "delivery_lng": 88.40,
                "package_weight_kg": 2.5,
            },
        },
        {
            "event_id": "dq-2",
            "event_type": "DriverAssigned",
            "order_id": "ord-clean-1",
            "occurred_at": "2026-12-21T10:01:00",
            "payload": {"order_id": "ord-clean-1", "driver_id": "drv-clean-1"},
        },
        {
            "event_id": "dq-3",
            "event_type": "OrderPickedUp",
            "order_id": "ord-clean-1",
            "occurred_at": "2026-12-21T10:03:00",
            "payload": {"order_id": "ord-clean-1", "driver_id": "drv-clean-1"},
        },
        {
            "event_id": "dq-4",
            "event_type": "OrderDelivered",
            "order_id": "ord-clean-1",
            "occurred_at": "2026-12-21T10:12:00",
            "payload": {"order_id": "ord-clean-1", "driver_id": "drv-clean-1"},
        },
    ]
    with SessionLocal() as db:
        ingest_kafka_events(events, db, driver_lookup={})


def test_all_quality_checks_pass_on_clean_star_schema():
    engine, SessionLocal = _setup_db()
    try:
        _seed_clean_order(SessionLocal)
        with SessionLocal() as db:
            report = run_all_quality_checks(db)
            assert report["all_passed"] is True
            for chk in report["checks"]:
                assert chk["passed"] is True
                assert chk["issue_count"] == 0
    finally:
        engine.dispose()


def test_quality_checks_detect_duplicates():
    engine, SessionLocal = _setup_db()
    try:
        _seed_clean_order(SessionLocal)
        with SessionLocal() as db:
            # Same order_id & event_type ingested under a second event_id
            db.add(
                EtlIngestedEvent(
                    event_id="dq-4-dup",
                    event_type="OrderDelivered",
                    order_id="ord-clean-1",
                    occurred_at=datetime(2026, 12, 21, 10, 13, 0),
                )
            )
            db.commit()

            res = check_duplicates(db)
            assert res.passed is False
            assert res.issue_count == 1
            assert res.details[0]["table"] == "etl_ingested_events"
            assert res.details[0]["event_type"] == "OrderDelivered"
    finally:
        engine.dispose()


def test_quality_checks_detect_missing_fields():
    engine, SessionLocal = _setup_db()
    try:
        with SessionLocal() as db:
            db.add(
                DimDate(
                    date_key=20261221,
                    full_date=datetime(2026, 12, 21).date(),
                    year=2026,
                    quarter=4,
                    month=12,
                    month_name="December",
                    day_of_month=21,
                    day_of_week=1,
                    day_name="Monday",
                    is_weekend=False,
                )
            )
            db.add(
                FactDelivery(
                    order_id="ord-missing-1",
                    date_key=20261221,
                    current_status="DELIVERED",
                    package_weight_kg=-1.0,
                    event_count=1,
                )
            )
            db.commit()

            res = check_missing_fields(db)
            assert res.passed is False
            assert res.issue_count == 1
            missing = set(res.details[0]["missing_fields"])
            assert {"created_at", "pickup_coordinates", "delivery_coordinates", "package_weight_kg", "driver_key", "delivered_at"}.issubset(missing)
    finally:
        engine.dispose()


def test_quality_checks_detect_invalid_status_changes():
    engine, SessionLocal = _setup_db()
    try:
        _seed_clean_order(SessionLocal)
        with SessionLocal() as db:
            # Terminal OrderDelivered followed by OrderCancelled is invalid
            db.add(
                EtlIngestedEvent(
                    event_id="dq-bad-trans",
                    event_type="OrderCancelled",
                    order_id="ord-clean-1",
                    occurred_at=datetime(2026, 12, 21, 10, 15, 0),
                )
            )
            fact = db.query(FactDelivery).filter_by(order_id="ord-clean-1").first()
            fact.cancelled_at = datetime(2026, 12, 21, 10, 15, 0)
            db.commit()

            res = check_invalid_status_changes(db)
            assert res.passed is False
            assert res.issue_count >= 2
    finally:
        engine.dispose()


def test_quality_checks_detect_order_vs_event_count_mismatch():
    engine, SessionLocal = _setup_db()
    try:
        _seed_clean_order(SessionLocal)
        with SessionLocal() as db:
            fact = db.query(FactDelivery).filter_by(order_id="ord-clean-1").first()
            fact.event_count = 99  # mismatched vs 4 ingested events
            db.add(
                EtlIngestedEvent(
                    event_id="dq-orphan",
                    event_type="OrderCreated",
                    order_id="ord-orphan-999",
                    occurred_at=datetime(2026, 12, 21, 11, 0, 0),
                )
            )
            db.commit()

            res = check_order_vs_event_counts(db)
            assert res.passed is False
            reasons = {d["reason"] for d in res.details}
            assert "fact_event_count_mismatch" in reasons
            assert "events_without_fact_delivery" in reasons
    finally:
        engine.dispose()
