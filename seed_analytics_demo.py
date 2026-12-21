"""
Deterministic historical delivery dataset generator and PostgreSQL seeder.

Populates realistic multi-day orders, deliveries, audit events, and idempotency
tokens so the Streamlit Data Analytics tab, SQL queries, and EDA notebook have
meaningful operational data immediately on startup.

Usage:
    # Seed 240 historical orders into PostgreSQL
    python seed_analytics_demo.py --orders 240

    # Export offline CSV snapshot for notebook / BI exploration
    python seed_analytics_demo.py --orders 240 --export-csv data/sample_deliveries.csv
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from api.utils.analytics_calc import haversine_km

KOLKATA_HUBS = [
    ("Central Hub, Esplanade", 22.5726, 88.3639),
    ("Salt Lake Sector V Tech Park", 22.5797, 88.4342),
    ("Park Street Commercial Zone", 22.5535, 88.3525),
    ("Ballygunge Distribution Point", 22.5280, 88.3659),
    ("New Town Action Area I", 22.5922, 88.4648),
    ("Howrah Logistics Terminal", 22.5851, 88.3426),
]

DELIVERY_ZONES = [
    ("Northside Business Park", 22.5950, 88.4000),
    ("South City Residential Tower", 22.5015, 88.3616),
    ("Rajarhat IT Corridor", 22.6150, 88.4580),
    ("Tollygunge Metro Hub", 22.4989, 88.3455),
    ("Dum Dum Airport Cargo Gate", 22.6420, 88.4310),
    ("Alipore Green Enclave", 22.5320, 88.3320),
    ("Gariahat Market Square", 22.5190, 88.3660),
    ("Lake Town Block B", 22.6070, 88.4030),
]


def _pick_hour_offset(rng: random.Random, total_hours: int) -> float:
    """Bias order creation toward lunch (12-14) and evening (18-21) peak windows."""
    while True:
        offset_hours = rng.uniform(0.25, float(total_hours))
        hour_of_day = int((24 - (offset_hours % 24)) % 24)
        is_peak = (12 <= hour_of_day <= 14) or (18 <= hour_of_day <= 21)
        if is_peak or rng.random() < 0.45:
            return offset_hours


def generate_synthetic_orders(
    count: int = 240,
    seed: int = 42,
    reference_time: Optional[datetime] = None,
    driver_ids: Optional[List[str]] = None,
    customer_id: str = "demo-customer-001",
    hours_back: int = 48,
) -> List[Dict[str, Any]]:
    """
    Generate deterministic synthetic order + delivery lifecycle records.
    """
    rng = random.Random(seed)
    now = reference_time or datetime(2026, 10, 23, 22, 0, 0)
    drivers = driver_ids or [f"demo-driver-{i}" for i in range(1, 5)]

    records: List[Dict[str, Any]] = []
    for idx in range(count):
        pickup_name, p_lat_base, p_lng_base = rng.choice(KOLKATA_HUBS)
        delivery_name, d_lat_base, d_lng_base = rng.choice(DELIVERY_ZONES)

        p_lat = round(p_lat_base + rng.uniform(-0.006, 0.006), 5)
        p_lng = round(p_lng_base + rng.uniform(-0.006, 0.006), 5)
        d_lat = round(d_lat_base + rng.uniform(-0.008, 0.008), 5)
        d_lng = round(d_lng_base + rng.uniform(-0.008, 0.008), 5)

        route_km = haversine_km(p_lat, p_lng, d_lat, d_lng)
        weight_kg = round(rng.uniform(0.5, 18.0), 2)

        age_hours = _pick_hour_offset(rng, hours_back)
        created_at = now - timedelta(hours=age_hours)
        is_peak = (12 <= created_at.hour <= 14) or (18 <= created_at.hour <= 21)

        # Recent orders (< 20 min old) can still be in-flight
        roll = rng.random()
        if age_hours < 0.35 and roll < 0.45:
            status = rng.choice(["ASSIGNED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY"])
        elif roll < 0.08:
            status = "CANCELLED"
        elif roll < 0.11:
            status = "FAILED"
        elif roll < 0.15 and age_hours < 2.0:
            status = rng.choice(["IN_TRANSIT", "OUT_FOR_DELIVERY"])
        else:
            status = "DELIVERED"

        order_id = str(uuid.UUID(int=rng.getrandbits(128)))
        driver_id = rng.choice(drivers) if status != "CANCELLED" or rng.random() < 0.3 else None

        # Peak hours + heavier/longer trips increase dispatch & transit durations
        peak_mult = 1.45 if is_peak else 1.0
        dispatch_sec = int(rng.uniform(6, 45) * peak_mult)
        pickup_sec = int((rng.uniform(90, 280) + weight_kg * 4.5) * peak_mult)
        transit_sec = int((140 + route_km * rng.uniform(55, 95) + weight_kg * 5.0) * peak_mult)

        assigned_at = created_at + timedelta(seconds=dispatch_sec) if driver_id else None
        picked_up_at = (
            assigned_at + timedelta(seconds=pickup_sec)
            if assigned_at and status in {"PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED"}
            else None
        )
        delivered_at = (
            picked_up_at + timedelta(seconds=transit_sec)
            if picked_up_at and status == "DELIVERED"
            else None
        )

        records.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "driver_id": driver_id,
                "pickup_address": pickup_name,
                "pickup_lat": p_lat,
                "pickup_lng": p_lng,
                "delivery_address": delivery_name,
                "delivery_lat": d_lat,
                "delivery_lng": d_lng,
                "route_km": round(route_km, 2),
                "package_weight_kg": weight_kg,
                "status": status,
                "is_peak_hour": is_peak,
                "created_at": created_at,
                "assigned_at": assigned_at,
                "picked_up_at": picked_up_at,
                "delivered_at": delivered_at,
            }
        )

    records.sort(key=lambda r: r["created_at"])
    return records


def export_records_to_csv(records: List[Dict[str, Any]], csv_path: str) -> None:
    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    fieldnames = [
        "order_id",
        "customer_id",
        "driver_id",
        "pickup_address",
        "pickup_lat",
        "pickup_lng",
        "delivery_address",
        "delivery_lat",
        "delivery_lng",
        "route_km",
        "package_weight_kg",
        "status",
        "is_peak_hour",
        "created_at",
        "assigned_at",
        "picked_up_at",
        "delivered_at",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for rec in records:
            row = dict(rec)
            for dt_key in ("created_at", "assigned_at", "picked_up_at", "delivered_at"):
                row[dt_key] = row[dt_key].isoformat() if row[dt_key] else ""
            writer.writerow(row)


async def seed_postgres_orders(order_count: int = 240, seed: int = 42) -> int:
    """Insert synthetic historical orders & deliveries into PostgreSQL."""
    from sqlalchemy.future import select
    from api.database import AsyncSessionLocal, Base, engine
    from api.models.entities import (
        Delivery,
        DeliveryEvent,
        Driver,
        Order,
        OrderStatus,
        ProcessedEvent,
        User,
        UserRole,
    )

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async with AsyncSessionLocal() as db:
        cust_res = await db.execute(select(User).filter(User.role == UserRole.CUSTOMER).limit(1))
        customer = cust_res.scalars().first()
        if not customer:
            raise RuntimeError("No customer found. Run `python init_db.py` first.")

        drv_res = await db.execute(select(Driver))
        drivers = drv_res.scalars().all()
        if not drivers:
            raise RuntimeError("No drivers found. Run `python init_db.py` first.")

        driver_ids = [d.id for d in drivers]
        records = generate_synthetic_orders(
            count=order_count,
            seed=seed,
            reference_time=datetime.utcnow(),
            driver_ids=driver_ids,
            customer_id=customer.id,
        )

        for rec in records:
            order = Order(
                id=rec["order_id"],
                customer_id=rec["customer_id"],
                pickup_address=rec["pickup_address"],
                pickup_lat=rec["pickup_lat"],
                pickup_lng=rec["pickup_lng"],
                delivery_address=rec["delivery_address"],
                delivery_lat=rec["delivery_lat"],
                delivery_lng=rec["delivery_lng"],
                package_weight_kg=rec["package_weight_kg"],
                status=OrderStatus(rec["status"]),
                created_at=rec["created_at"],
                updated_at=rec["delivered_at"] or rec["picked_up_at"] or rec["assigned_at"] or rec["created_at"],
            )
            db.add(order)

            db.add(
                DeliveryEvent(
                    order_id=rec["order_id"],
                    event_type="OrderCreated",
                    payload=json.dumps({"order_id": rec["order_id"], "weight": rec["package_weight_kg"]}),
                    occurred_at=rec["created_at"],
                )
            )

            if rec["driver_id"] and rec["assigned_at"]:
                db.add(
                    Delivery(
                        order_id=rec["order_id"],
                        driver_id=rec["driver_id"],
                        assigned_at=rec["assigned_at"],
                        picked_up_at=rec["picked_up_at"],
                        delivered_at=rec["delivered_at"],
                    )
                )
                db.add(
                    DeliveryEvent(
                        order_id=rec["order_id"],
                        event_type="DriverAssigned",
                        payload=json.dumps({"driver_id": rec["driver_id"]}),
                        occurred_at=rec["assigned_at"],
                    )
                )
                db.add(
                    ProcessedEvent(
                        event_id=f"demo-evt-{rec['order_id']}",
                        event_type="OrderCreated",
                        order_id=rec["order_id"],
                        processed_at=rec["assigned_at"],
                    )
                )

            if rec["picked_up_at"]:
                db.add(
                    DeliveryEvent(
                        order_id=rec["order_id"],
                        event_type="OrderPickedUp",
                        occurred_at=rec["picked_up_at"],
                    )
                )
            if rec["delivered_at"]:
                db.add(
                    DeliveryEvent(
                        order_id=rec["order_id"],
                        event_type="OrderDelivered",
                        occurred_at=rec["delivered_at"],
                    )
                )
            if rec["status"] == "CANCELLED":
                db.add(
                    DeliveryEvent(
                        order_id=rec["order_id"],
                        event_type="OrderCancelled",
                        occurred_at=rec["created_at"] + timedelta(minutes=2),
                    )
                )

        await db.commit()
    return len(records)


def main():
    parser = argparse.ArgumentParser(description="Seed LogiStream historical analytics data.")
    parser.add_argument("--orders", type=int, default=240, help="Number of historical orders to generate")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--export-csv", type=str, default=None, help="Export synthetic dataset to CSV without DB")
    args = parser.parse_args()

    if args.export_csv:
        records = generate_synthetic_orders(count=args.orders, seed=args.seed)
        export_records_to_csv(records, args.export_csv)
        print(f"Exported {len(records)} orders to {args.export_csv}")
    else:
        inserted = asyncio.run(seed_postgres_orders(order_count=args.orders, seed=args.seed))
        print(f"Seeded {inserted} historical orders into PostgreSQL.")


if __name__ == "__main__":
    main()
