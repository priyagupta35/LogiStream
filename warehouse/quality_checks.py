import argparse
import json
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional

from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session, sessionmaker

from api.config import settings
from warehouse.kafka_etl import normalize_sync_db_url
from warehouse.models import DimDate, DimDriver, EtlIngestedEvent, FactDelivery

ALLOWED_EVENT_TRANSITIONS: Dict[Optional[str], set[str]] = {
    None: {"OrderCreated"},
    "OrderCreated": {"DriverAssigned", "OrderCancelled", "OrderFailed"},
    "DriverAssigned": {"OrderPickedUp", "OrderCancelled", "OrderFailed"},
    "OrderPickedUp": {"InTransit", "OrderDelivered", "OrderCancelled", "OrderFailed"},
    "InTransit": {"OutForDelivery", "OrderDelivered", "OrderCancelled", "OrderFailed"},
    "OutForDelivery": {"OrderDelivered", "OrderCancelled", "OrderFailed"},
    "OrderDelivered": set(),
    "OrderCancelled": set(),
    "OrderFailed": set(),
}

ASSIGNED_OR_LATER_STATUSES = {"ASSIGNED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"}


@dataclass
class QualityCheckResult:
    name: str
    passed: bool
    issue_count: int
    details: List[Dict[str, Any]]


def check_duplicates(db: Session) -> QualityCheckResult:
    """Detect duplicate natural keys in star schema tables and duplicate event types per order."""
    issues: List[Dict[str, Any]] = []

    dup_orders = db.execute(
        select(FactDelivery.order_id, func.count(FactDelivery.delivery_key))
        .group_by(FactDelivery.order_id)
        .having(func.count(FactDelivery.delivery_key) > 1)
    ).all()
    for order_id, cnt in dup_orders:
        issues.append({"table": "fact_delivery", "order_id": order_id, "count": cnt})

    dup_drivers = db.execute(
        select(DimDriver.driver_id, func.count(DimDriver.driver_key))
        .group_by(DimDriver.driver_id)
        .having(func.count(DimDriver.driver_key) > 1)
    ).all()
    for driver_id, cnt in dup_drivers:
        issues.append({"table": "dim_driver", "driver_id": driver_id, "count": cnt})

    dup_dates = db.execute(
        select(DimDate.full_date, func.count(DimDate.date_key))
        .group_by(DimDate.full_date)
        .having(func.count(DimDate.date_key) > 1)
    ).all()
    for full_date, cnt in dup_dates:
        issues.append({"table": "dim_date", "full_date": str(full_date), "count": cnt})

    dup_order_events = db.execute(
        select(
            EtlIngestedEvent.order_id,
            EtlIngestedEvent.event_type,
            func.count(EtlIngestedEvent.event_id),
        )
        .group_by(EtlIngestedEvent.order_id, EtlIngestedEvent.event_type)
        .having(func.count(EtlIngestedEvent.event_id) > 1)
    ).all()
    for order_id, event_type, cnt in dup_order_events:
        issues.append(
            {
                "table": "etl_ingested_events",
                "order_id": order_id,
                "event_type": event_type,
                "count": cnt,
            }
        )

    return QualityCheckResult(
        name="duplicates",
        passed=len(issues) == 0,
        issue_count=len(issues),
        details=issues,
    )


def check_missing_fields(db: Session) -> QualityCheckResult:
    """Verify required columns are populated across fact_delivery and dim_driver."""
    issues: List[Dict[str, Any]] = []

    facts = db.execute(select(FactDelivery)).scalars().all()
    for fact in facts:
        missing: List[str] = []
        if not fact.order_id or not fact.order_id.strip():
            missing.append("order_id")
        if fact.date_key is None:
            missing.append("date_key")
        if not fact.current_status or not fact.current_status.strip():
            missing.append("current_status")
        if fact.created_at is None:
            missing.append("created_at")
        if fact.pickup_lat is None or fact.pickup_lng is None:
            missing.append("pickup_coordinates")
        if fact.delivery_lat is None or fact.delivery_lng is None:
            missing.append("delivery_coordinates")
        if fact.package_weight_kg is None or fact.package_weight_kg <= 0:
            missing.append("package_weight_kg")

        if fact.current_status in ASSIGNED_OR_LATER_STATUSES:
            if fact.driver_key is None:
                missing.append("driver_key")
            if fact.assigned_at is None:
                missing.append("assigned_at")
        if fact.current_status == "DELIVERED" and fact.delivered_at is None:
            missing.append("delivered_at")

        if missing:
            issues.append(
                {
                    "table": "fact_delivery",
                    "order_id": fact.order_id,
                    "missing_fields": missing,
                }
            )

    drivers = db.execute(select(DimDriver)).scalars().all()
    for drv in drivers:
        if not drv.driver_id or not drv.driver_id.strip():
            issues.append(
                {
                    "table": "dim_driver",
                    "driver_key": drv.driver_key,
                    "missing_fields": ["driver_id"],
                }
            )

    return QualityCheckResult(
        name="missing_fields",
        passed=len(issues) == 0,
        issue_count=len(issues),
        details=issues,
    )


def validate_event_sequence(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Validate chronological status transition sequence for a single order's events."""
    issues: List[Dict[str, Any]] = []
    prev_event: Optional[str] = None
    for ev in events:
        etype = ev.get("event_type")
        allowed = ALLOWED_EVENT_TRANSITIONS.get(prev_event)
        if allowed is None or etype not in allowed:
            issues.append(
                {
                    "order_id": ev.get("order_id"),
                    "from_event": prev_event,
                    "to_event": etype,
                    "occurred_at": str(ev.get("occurred_at")),
                }
            )
        prev_event = etype
    return issues


def check_invalid_status_changes(db: Session) -> QualityCheckResult:
    """Validate event transition state machine and chronological stage timestamps."""
    issues: List[Dict[str, Any]] = []

    events = db.execute(
        select(EtlIngestedEvent).order_by(
            EtlIngestedEvent.order_id.asc(),
            EtlIngestedEvent.occurred_at.asc(),
            EtlIngestedEvent.ingested_at.asc(),
        )
    ).scalars().all()

    by_order: Dict[str, List[Dict[str, Any]]] = {}
    for ev in events:
        by_order.setdefault(ev.order_id, []).append(
            {
                "order_id": ev.order_id,
                "event_type": ev.event_type,
                "occurred_at": ev.occurred_at,
            }
        )

    for _, order_events in by_order.items():
        issues.extend(validate_event_sequence(order_events))

    facts = db.execute(select(FactDelivery)).scalars().all()
    for fact in facts:
        if fact.created_at and fact.assigned_at and fact.assigned_at < fact.created_at:
            issues.append({"order_id": fact.order_id, "reason": "assigned_at precedes created_at"})
        if fact.assigned_at and fact.picked_up_at and fact.picked_up_at < fact.assigned_at:
            issues.append({"order_id": fact.order_id, "reason": "picked_up_at precedes assigned_at"})
        if fact.picked_up_at and fact.delivered_at and fact.delivered_at < fact.picked_up_at:
            issues.append({"order_id": fact.order_id, "reason": "delivered_at precedes picked_up_at"})
        if fact.delivered_at and fact.cancelled_at:
            issues.append({"order_id": fact.order_id, "reason": "order has both delivered_at and cancelled_at"})

    return QualityCheckResult(
        name="invalid_status_changes",
        passed=len(issues) == 0,
        issue_count=len(issues),
        details=issues,
    )


def check_order_vs_event_counts(db: Session) -> QualityCheckResult:
    """Reconcile order counts vs ingested event counts (and OLTP counts if available)."""
    issues: List[Dict[str, Any]] = []

    fact_rows = db.execute(select(FactDelivery.order_id, FactDelivery.event_count, FactDelivery.current_status)).all()
    event_counts = dict(
        db.execute(
            select(EtlIngestedEvent.order_id, func.count(EtlIngestedEvent.event_id))
            .group_by(EtlIngestedEvent.order_id)
        ).all()
    )
    created_orders = {
        row[0]
        for row in db.execute(
            select(EtlIngestedEvent.order_id).filter(EtlIngestedEvent.event_type == "OrderCreated")
        ).all()
    }
    delivered_event_orders = {
        row[0]
        for row in db.execute(
            select(EtlIngestedEvent.order_id).filter(EtlIngestedEvent.event_type == "OrderDelivered")
        ).all()
    }

    fact_order_ids = set()
    for order_id, fact_ev_count, status in fact_rows:
        fact_order_ids.add(order_id)
        ingested_cnt = event_counts.get(order_id, 0)
        if fact_ev_count != ingested_cnt:
            issues.append(
                {
                    "reason": "fact_event_count_mismatch",
                    "order_id": order_id,
                    "fact_event_count": fact_ev_count,
                    "ingested_event_count": ingested_cnt,
                }
            )
        if order_id not in created_orders:
            issues.append({"reason": "missing_OrderCreated_event", "order_id": order_id})
        if status == "DELIVERED" and order_id not in delivered_event_orders:
            issues.append({"reason": "delivered_fact_missing_OrderDelivered_event", "order_id": order_id})

    for orphan_order_id in set(event_counts.keys()) - fact_order_ids:
        issues.append({"reason": "events_without_fact_delivery", "order_id": orphan_order_id})

    # Optional OLTP reconciliation when operational tables exist in the same database
    try:
        oltp_orders = db.execute(text("SELECT COUNT(*) FROM orders")).scalar()
        oltp_events_orders = db.execute(text("SELECT COUNT(DISTINCT order_id) FROM delivery_events")).scalar()
        if oltp_orders is not None and oltp_events_orders is not None and oltp_orders != oltp_events_orders:
            issues.append(
                {
                    "reason": "oltp_orders_vs_delivery_events_mismatch",
                    "oltp_orders": oltp_orders,
                    "orders_with_events": oltp_events_orders,
                }
            )
        if oltp_orders is not None and len(fact_rows) != oltp_orders:
            issues.append(
                {
                    "reason": "oltp_orders_vs_fact_delivery_mismatch",
                    "oltp_orders": oltp_orders,
                    "fact_delivery_orders": len(fact_rows),
                }
            )
    except Exception:
        db.rollback()

    return QualityCheckResult(
        name="order_vs_event_counts",
        passed=len(issues) == 0,
        issue_count=len(issues),
        details=issues,
    )


def run_all_quality_checks(db: Session) -> Dict[str, Any]:
    results = [
        check_duplicates(db),
        check_missing_fields(db),
        check_invalid_status_changes(db),
        check_order_vs_event_counts(db),
    ]
    return {
        "all_passed": all(r.passed for r in results),
        "checks": [asdict(r) for r in results],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run star schema data quality checks.")
    parser.add_argument("--database-url", default=settings.SYNC_DATABASE_URL, help="PostgreSQL sync URL")
    args = parser.parse_args()

    engine = create_engine(normalize_sync_db_url(args.database_url), echo=False)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with SessionLocal() as db:
            report = run_all_quality_checks(db)
        print(json.dumps(report, indent=2, default=str))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
