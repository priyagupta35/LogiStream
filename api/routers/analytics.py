from datetime import datetime, timedelta
from typing import Any, Dict, List, Literal, Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import selectinload

from api.database import get_db
from api.models.entities import Delivery, DeliveryEvent, Driver, Order, ProcessedEvent
from api.schemas.schemas import (
    AnalyticsFunnelResponse,
    AnalyticsHotspotsResponse,
    AnalyticsInsightsResponse,
    AnalyticsPipelineResponse,
    AnalyticsSummaryResponse,
    DriverPerformanceItem,
    TimeseriesBucketItem,
)
from api.utils.analytics_calc import (
    compute_driver_leaderboard,
    compute_funnel_metrics,
    compute_spatial_hotspots,
    compute_statistical_insights,
    compute_summary_metrics,
    compute_timeseries_metrics,
)

router = APIRouter(prefix="/analytics", tags=["Logistics Analytics & SLA"])


async def _fetch_order_records(db: AsyncSession, hours: Optional[int]) -> List[Dict[str, Any]]:
    query = select(Order).options(selectinload(Order.delivery))
    if hours is not None:
        cutoff = datetime.utcnow() - timedelta(hours=hours)
        query = query.filter(Order.created_at >= cutoff)

    res = await db.execute(query)
    orders = res.scalars().all()
    records: List[Dict[str, Any]] = []
    for o in orders:
        records.append(
            {
                "id": o.id,
                "status": o.status,
                "package_weight_kg": o.package_weight_kg,
                "pickup_address": o.pickup_address,
                "pickup_lat": o.pickup_lat,
                "pickup_lng": o.pickup_lng,
                "delivery_address": o.delivery_address,
                "delivery_lat": o.delivery_lat,
                "delivery_lng": o.delivery_lng,
                "created_at": o.created_at,
                "assigned_at": o.delivery.assigned_at if o.delivery else None,
                "picked_up_at": o.delivery.picked_up_at if o.delivery else None,
                "delivered_at": o.delivery.delivered_at if o.delivery else None,
            }
        )
    return records


async def _fetch_driver_records(db: AsyncSession) -> List[Dict[str, Any]]:
    res = await db.execute(select(Driver).options(selectinload(Driver.user)))
    drivers = res.scalars().all()
    return [
        {
            "id": d.id,
            "full_name": d.user.full_name if d.user else None,
            "vehicle_type": d.vehicle_type,
            "status": d.status,
        }
        for d in drivers
    ]


@router.get("/summary", response_model=AnalyticsSummaryResponse)
async def get_analytics_summary(
    sla_minutes: float = Query(15.0, ge=1.0, le=1440.0),
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """Aggregate KPI summary, stage latencies (P50/P95), SLA compliance, and fleet utilization."""
    orders = await _fetch_order_records(db, hours)
    drivers = await _fetch_driver_records(db)
    return compute_summary_metrics(orders, drivers, sla_minutes=sla_minutes)


@router.get("/funnel", response_model=AnalyticsFunnelResponse)
async def get_analytics_funnel(
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """Order status distribution and lifecycle progression funnel."""
    orders = await _fetch_order_records(db, hours)
    return compute_funnel_metrics(orders)


@router.get("/drivers", response_model=List[DriverPerformanceItem])
async def get_driver_analytics(
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """Per-driver delivery leaderboard, completion rates, payload, and distance metrics."""
    drivers = await _fetch_driver_records(db)

    query = select(Delivery).options(selectinload(Delivery.order))
    if hours is not None:
        cutoff = datetime.utcnow() - timedelta(hours=hours)
        query = query.filter(Delivery.assigned_at >= cutoff)
    res = await db.execute(query)
    deliveries = res.scalars().all()

    delivery_records = [
        {
            "driver_id": deliv.driver_id,
            "order_status": deliv.order.status if deliv.order else "CREATED",
            "package_weight_kg": deliv.order.package_weight_kg if deliv.order else 0.0,
            "pickup_lat": deliv.order.pickup_lat if deliv.order else None,
            "pickup_lng": deliv.order.pickup_lng if deliv.order else None,
            "delivery_lat": deliv.order.delivery_lat if deliv.order else None,
            "delivery_lng": deliv.order.delivery_lng if deliv.order else None,
            "assigned_at": deliv.assigned_at,
            "picked_up_at": deliv.picked_up_at,
            "delivered_at": deliv.delivered_at,
        }
        for deliv in deliveries
    ]
    return compute_driver_leaderboard(drivers, delivery_records)


@router.get("/timeseries", response_model=List[TimeseriesBucketItem])
async def get_analytics_timeseries(
    granularity: Literal["hour", "day"] = Query("hour"),
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """Chronological throughput, completions, payload volume, and fulfillment speed."""
    orders = await _fetch_order_records(db, hours)
    return compute_timeseries_metrics(orders, granularity=granularity)


@router.get("/hotspots", response_model=AnalyticsHotspotsResponse)
async def get_spatial_hotspots(
    precision: int = Query(2, ge=1, le=4),
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """Spatial demand grid cells (pickup/delivery hotspots) and route distance distribution."""
    orders = await _fetch_order_records(db, hours)
    return compute_spatial_hotspots(orders, precision=precision)


@router.get("/pipeline", response_model=AnalyticsPipelineResponse)
async def get_pipeline_analytics(db: AsyncSession = Depends(get_db)):
    """Audit event counts and Kafka idempotency deduplication health."""
    ev_res = await db.execute(
        select(DeliveryEvent.event_type, func.count(DeliveryEvent.id))
        .group_by(DeliveryEvent.event_type)
        .order_by(func.count(DeliveryEvent.id).desc())
    )
    breakdown = [{"event_type": etype, "count": cnt} for etype, cnt in ev_res.all()]
    total_audit = sum(item["count"] for item in breakdown)

    proc_res = await db.execute(select(func.count(ProcessedEvent.event_id)))
    total_processed = proc_res.scalar() or 0

    return {
        "total_audit_events": total_audit,
        "total_processed_idempotency_tokens": total_processed,
        "event_breakdown": breakdown,
    }


@router.get("/insights", response_model=AnalyticsInsightsResponse)
async def get_statistical_insights(
    sla_minutes: float = Query(15.0, ge=1.0, le=1440.0),
    hours: Optional[int] = Query(None, ge=1, le=8760),
    db: AsyncSession = Depends(get_db),
):
    """
    Inferential statistics, Peak vs. Off-Peak hypothesis tests (Z-test & Welch t-test),
    IQR/Z-score anomaly detection, Pareto hub SLA breach attribution, and OLS ETA regression.
    """
    orders = await _fetch_order_records(db, hours)
    return compute_statistical_insights(orders, sla_minutes=sla_minutes)
