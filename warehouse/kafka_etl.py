import argparse
import asyncio
import json
import logging
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session, sessionmaker

from api.config import settings
from api.utils.analytics_calc import haversine_km
from warehouse.models import DimDate, DimDriver, EtlIngestedEvent, FactDelivery, WarehouseBase

logging.basicConfig(level=logging.INFO, format="%(asctime)s [WAREHOUSE-ETL] %(levelname)s - %(message)s")
logger = logging.getLogger("logistream.warehouse.etl")

SLA_TARGET_SECONDS = 900.0

EVENT_TO_STATUS = {
    "OrderCreated": "CREATED",
    "DriverAssigned": "ASSIGNED",
    "OrderPickedUp": "PICKED_UP",
    "InTransit": "IN_TRANSIT",
    "OutForDelivery": "OUT_FOR_DELIVERY",
    "OrderDelivered": "DELIVERED",
    "OrderCancelled": "CANCELLED",
    "OrderFailed": "FAILED",
}

STATUS_PRIORITY = {
    "CREATED": 1,
    "ASSIGNED": 2,
    "PICKED_UP": 3,
    "IN_TRANSIT": 4,
    "OUT_FOR_DELIVERY": 5,
    "DELIVERED": 6,
    "CANCELLED": 6,
    "FAILED": 6,
}


def parse_timestamp(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    if isinstance(value, (int, float)):
        return datetime.utcfromtimestamp(value)
    if isinstance(value, str):
        text_val = value.strip()
        if not text_val:
            return None
        if text_val.endswith("Z"):
            text_val = text_val[:-1] + "+00:00"
        dt = datetime.fromisoformat(text_val)
        return dt.replace(tzinfo=None) if dt.tzinfo else dt
    return None


def upsert_dim_date(db: Session, dt: datetime) -> DimDate:
    d = dt.date()
    date_key = int(d.strftime("%Y%m%d"))
    existing = db.get(DimDate, date_key)
    if existing is not None:
        return existing

    dim_date = DimDate(
        date_key=date_key,
        full_date=d,
        year=d.year,
        quarter=((d.month - 1) // 3) + 1,
        month=d.month,
        month_name=d.strftime("%B"),
        day_of_month=d.day,
        day_of_week=d.isoweekday(),
        day_name=d.strftime("%A"),
        is_weekend=d.isoweekday() >= 6,
    )
    db.add(dim_date)
    db.flush()
    return dim_date


def upsert_dim_driver(
    db: Session,
    driver_id: str,
    driver_info: Optional[Dict[str, Any]] = None,
) -> DimDriver:
    existing = db.execute(
        select(DimDriver).filter(DimDriver.driver_id == driver_id)
    ).scalars().first()

    info = driver_info or {}
    if existing is not None:
        if info.get("driver_name"):
            existing.driver_name = info["driver_name"]
        if info.get("vehicle_type"):
            existing.vehicle_type = info["vehicle_type"]
        if info.get("current_status"):
            existing.current_status = info["current_status"]
        existing.updated_at = datetime.utcnow()
        return existing

    dim_driver = DimDriver(
        driver_id=driver_id,
        driver_name=info.get("driver_name"),
        vehicle_type=info.get("vehicle_type"),
        current_status=info.get("current_status"),
        updated_at=datetime.utcnow(),
    )
    db.add(dim_driver)
    db.flush()
    return dim_driver


def load_driver_lookup_from_oltp(db: Session) -> Dict[str, Dict[str, Any]]:
    """Load driver metadata from OLTP tables if present; return empty dict otherwise."""
    try:
        rows = db.execute(
            text(
                "SELECT d.id, u.full_name, d.vehicle_type, d.status::text "
                "FROM drivers d LEFT JOIN users u ON u.id = d.user_id"
            )
        ).fetchall()
        return {
            row[0]: {
                "driver_name": row[1],
                "vehicle_type": row[2],
                "current_status": row[3],
            }
            for row in rows
        }
    except Exception:
        db.rollback()
        return {}


def _recompute_metrics(fact: FactDelivery) -> None:
    if (
        fact.pickup_lat is not None
        and fact.pickup_lng is not None
        and fact.delivery_lat is not None
        and fact.delivery_lng is not None
    ):
        fact.route_distance_km = round(
            haversine_km(fact.pickup_lat, fact.pickup_lng, fact.delivery_lat, fact.delivery_lng),
            3,
        )

    if fact.created_at and fact.assigned_at:
        fact.dispatch_seconds = max(0.0, (fact.assigned_at - fact.created_at).total_seconds())
    if fact.assigned_at and fact.picked_up_at:
        fact.pickup_seconds = max(0.0, (fact.picked_up_at - fact.assigned_at).total_seconds())
    if fact.picked_up_at and fact.delivered_at:
        fact.transit_seconds = max(0.0, (fact.delivered_at - fact.picked_up_at).total_seconds())
    if fact.created_at and fact.delivered_at:
        fact.delivery_duration_seconds = max(0.0, (fact.delivered_at - fact.created_at).total_seconds())
        fact.sla_met_15m = fact.delivery_duration_seconds <= SLA_TARGET_SECONDS

    fact.is_delivered = fact.current_status == "DELIVERED"
    fact.is_failed = fact.current_status == "FAILED"
    fact.is_cancelled = fact.current_status == "CANCELLED"


def _apply_event_to_fact(
    fact: FactDelivery,
    event_type: str,
    occurred_at: datetime,
    payload: Dict[str, Any],
    driver_key: Optional[int],
) -> None:
    if driver_key is not None:
        fact.driver_key = driver_key

    if payload.get("customer_id"):
        fact.customer_id = str(payload["customer_id"])
    if payload.get("package_weight_kg") is not None:
        fact.package_weight_kg = float(payload["package_weight_kg"])

    pickup_coords = payload.get("pickup")
    if isinstance(pickup_coords, (list, tuple)) and len(pickup_coords) == 2:
        fact.pickup_lat = float(pickup_coords[0])
        fact.pickup_lng = float(pickup_coords[1])
    if payload.get("pickup_lat") is not None and payload.get("pickup_lng") is not None:
        fact.pickup_lat = float(payload["pickup_lat"])
        fact.pickup_lng = float(payload["pickup_lng"])

    delivery_coords = payload.get("delivery")
    if isinstance(delivery_coords, (list, tuple)) and len(delivery_coords) == 2:
        fact.delivery_lat = float(delivery_coords[0])
        fact.delivery_lng = float(delivery_coords[1])
    if payload.get("delivery_lat") is not None and payload.get("delivery_lng") is not None:
        fact.delivery_lat = float(payload["delivery_lat"])
        fact.delivery_lng = float(payload["delivery_lng"])

    if event_type == "OrderCreated":
        fact.created_at = min(fact.created_at, occurred_at) if fact.created_at else occurred_at
    elif event_type == "DriverAssigned":
        fact.assigned_at = min(fact.assigned_at, occurred_at) if fact.assigned_at else occurred_at
    elif event_type == "OrderPickedUp":
        fact.picked_up_at = min(fact.picked_up_at, occurred_at) if fact.picked_up_at else occurred_at
    elif event_type == "InTransit":
        fact.in_transit_at = min(fact.in_transit_at, occurred_at) if fact.in_transit_at else occurred_at
    elif event_type == "OutForDelivery":
        fact.out_for_delivery_at = min(fact.out_for_delivery_at, occurred_at) if fact.out_for_delivery_at else occurred_at
    elif event_type == "OrderDelivered":
        fact.delivered_at = max(fact.delivered_at, occurred_at) if fact.delivered_at else occurred_at
    elif event_type == "OrderCancelled":
        fact.cancelled_at = max(fact.cancelled_at, occurred_at) if fact.cancelled_at else occurred_at
    elif event_type == "OrderFailed":
        fact.failed_at = max(fact.failed_at, occurred_at) if fact.failed_at else occurred_at

    new_status = EVENT_TO_STATUS.get(event_type)
    if new_status:
        curr_prio = STATUS_PRIORITY.get(fact.current_status, 0)
        new_prio = STATUS_PRIORITY.get(new_status, 0)
        if new_prio >= curr_prio:
            fact.current_status = new_status

    fact.event_count = (fact.event_count or 0) + 1
    fact.last_event_at = max(fact.last_event_at, occurred_at) if fact.last_event_at else occurred_at
    _recompute_metrics(fact)


def ingest_kafka_events(
    events: Iterable[Dict[str, Any]],
    db: Session,
    driver_lookup: Optional[Dict[str, Dict[str, Any]]] = None,
) -> Dict[str, int]:
    """
    Idempotently load a sequence of Kafka EventEnvelope dicts into
    dim_date, dim_driver, and fact_delivery.
    """
    lookup = driver_lookup if driver_lookup is not None else load_driver_lookup_from_oltp(db)
    stats = {"processed": 0, "skipped_duplicate": 0, "skipped_invalid": 0}

    for raw in events:
        event_id = raw.get("event_id")
        event_type = raw.get("event_type")
        order_id = raw.get("order_id")
        payload = raw.get("payload") or {}
        if not event_id or not event_type or not order_id:
            stats["skipped_invalid"] += 1
            continue

        # 1. Event-level deduplication for idempotent reruns
        if db.get(EtlIngestedEvent, str(event_id)) is not None:
            stats["skipped_duplicate"] += 1
            continue

        occurred_at = parse_timestamp(raw.get("occurred_at")) or datetime.utcnow()
        dim_date = upsert_dim_date(db, occurred_at)

        driver_key: Optional[int] = None
        driver_id = payload.get("driver_id")
        if driver_id:
            dim_drv = upsert_dim_driver(db, str(driver_id), lookup.get(str(driver_id)))
            driver_key = dim_drv.driver_key

        # 2. Order-grain upsert on fact_delivery (order_id UNIQUE)
        fact = db.execute(
            select(FactDelivery).filter(FactDelivery.order_id == str(order_id))
        ).scalars().first()

        if fact is None:
            fact = FactDelivery(
                order_id=str(order_id),
                date_key=dim_date.date_key,
                driver_key=driver_key,
                current_status=EVENT_TO_STATUS.get(event_type, "CREATED"),
                event_count=0,
            )
            db.add(fact)
            db.flush()
        elif event_type == "OrderCreated":
            # Anchor date_key on the OrderCreated date if an out-of-order event arrived first
            fact.date_key = dim_date.date_key

        _apply_event_to_fact(
            fact=fact,
            event_type=str(event_type),
            occurred_at=occurred_at,
            payload=payload,
            driver_key=driver_key,
        )

        db.add(
            EtlIngestedEvent(
                event_id=str(event_id),
                topic=raw.get("_topic"),
                event_type=str(event_type),
                order_id=str(order_id),
                occurred_at=occurred_at,
                raw_payload=json.dumps(raw),
            )
        )
        db.flush()
        stats["processed"] += 1

    db.commit()
    return stats


def normalize_sync_db_url(database_url: str) -> str:
    """Ensure postgresql:// URLs explicitly use psycopg2 from requirements.txt."""
    if database_url.startswith("postgresql://"):
        return database_url.replace("postgresql://", "postgresql+psycopg2://", 1)
    if database_url.startswith("postgresql+asyncpg://"):
        return database_url.replace("postgresql+asyncpg://", "postgresql+psycopg2://", 1)
    return database_url


async def consume_kafka_to_star_schema(
    bootstrap_servers: str = settings.KAFKA_BOOTSTRAP_SERVERS,
    database_url: str = settings.SYNC_DATABASE_URL,
    group_id: str = "warehouse-star-schema-loader",
    idle_timeout_ms: int = 3000,
    max_events: Optional[int] = None,
) -> Dict[str, int]:
    """Read Kafka events from orders.events and delivery.events and load into PostgreSQL."""
    from aiokafka import AIOKafkaConsumer

    engine = create_engine(normalize_sync_db_url(database_url), echo=False)
    WarehouseBase.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

    consumer = AIOKafkaConsumer(
        settings.KAFKA_ORDER_EVENTS_TOPIC,
        settings.KAFKA_DELIVERY_EVENTS_TOPIC,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    def _load_lookup() -> Dict[str, Dict[str, Any]]:
        with SessionLocal() as db:
            return load_driver_lookup_from_oltp(db)

    def _ingest_batch(batch_events: List[Dict[str, Any]], lookup: Dict[str, Dict[str, Any]]) -> Dict[str, int]:
        with SessionLocal() as db:
            return ingest_kafka_events(batch_events, db, driver_lookup=lookup)

    driver_lookup = await asyncio.to_thread(_load_lookup)
    totals = {"processed": 0, "skipped_duplicate": 0, "skipped_invalid": 0}
    total_seen = 0

    await consumer.start()
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=idle_timeout_ms, max_records=250)
            if not batches:
                break

            batch_events: List[Dict[str, Any]] = []
            for tp, messages in batches.items():
                for msg in messages:
                    try:
                        parsed = json.loads(msg.value.decode("utf-8"))
                        parsed["_topic"] = tp.topic
                        batch_events.append(parsed)
                    except Exception as exc:
                        logger.warning(f"Skipping unreadable Kafka message at {tp.topic}@{msg.offset}: {exc}")
                    total_seen += 1
                    if max_events and total_seen >= max_events:
                        break
                if max_events and total_seen >= max_events:
                    break

            if batch_events:
                batch_stats = await asyncio.to_thread(_ingest_batch, batch_events, driver_lookup)
                for k, v in batch_stats.items():
                    totals[k] = totals.get(k, 0) + v

            await consumer.commit()
            if max_events and total_seen >= max_events:
                break

        return totals
    finally:
        await consumer.stop()
        engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Kafka events into PostgreSQL star schema.")
    parser.add_argument("--group-id", default="warehouse-star-schema-loader", help="Kafka consumer group ID")
    parser.add_argument("--idle-timeout-ms", type=int, default=3000, help="Poll idle timeout in ms")
    parser.add_argument("--max-events", type=int, default=None, help="Optional cap on messages per run")
    args = parser.parse_args()

    stats = asyncio.run(
        consume_kafka_to_star_schema(
            group_id=args.group_id,
            idle_timeout_ms=args.idle_timeout_ms,
            max_events=args.max_events,
        )
    )
    print(f"Star schema ETL complete: {stats}")


if __name__ == "__main__":
    main()
