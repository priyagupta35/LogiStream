from datetime import date, datetime
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import declarative_base, relationship

WarehouseBase = declarative_base()


class DimDate(WarehouseBase):
    __tablename__ = "dim_date"

    date_key = Column(Integer, primary_key=True)  # YYYYMMDD
    full_date = Column(Date, unique=True, nullable=False, index=True)
    year = Column(Integer, nullable=False)
    quarter = Column(Integer, nullable=False)
    month = Column(Integer, nullable=False)
    month_name = Column(String(20), nullable=False)
    day_of_month = Column(Integer, nullable=False)
    day_of_week = Column(Integer, nullable=False)  # ISO 1=Monday .. 7=Sunday
    day_name = Column(String(20), nullable=False)
    is_weekend = Column(Boolean, nullable=False)

    deliveries = relationship("FactDelivery", back_populates="date_dim")


class DimDriver(WarehouseBase):
    __tablename__ = "dim_driver"

    driver_key = Column(Integer, primary_key=True, autoincrement=True)
    driver_id = Column(String(36), unique=True, nullable=False, index=True)
    driver_name = Column(String(255), nullable=True)
    vehicle_type = Column(String(50), nullable=True)
    current_status = Column(String(30), nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    deliveries = relationship("FactDelivery", back_populates="driver_dim")


class FactDelivery(WarehouseBase):
    __tablename__ = "fact_delivery"

    delivery_key = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String(36), unique=True, nullable=False, index=True)
    date_key = Column(Integer, ForeignKey("dim_date.date_key"), nullable=False, index=True)
    driver_key = Column(Integer, ForeignKey("dim_driver.driver_key"), nullable=True, index=True)
    customer_id = Column(String(36), nullable=True)

    current_status = Column(String(30), nullable=False, index=True)
    pickup_lat = Column(Float, nullable=True)
    pickup_lng = Column(Float, nullable=True)
    delivery_lat = Column(Float, nullable=True)
    delivery_lng = Column(Float, nullable=True)
    route_distance_km = Column(Float, nullable=True)
    package_weight_kg = Column(Float, nullable=True)

    created_at = Column(DateTime, nullable=True, index=True)
    assigned_at = Column(DateTime, nullable=True)
    picked_up_at = Column(DateTime, nullable=True)
    in_transit_at = Column(DateTime, nullable=True)
    out_for_delivery_at = Column(DateTime, nullable=True)
    delivered_at = Column(DateTime, nullable=True)
    cancelled_at = Column(DateTime, nullable=True)
    failed_at = Column(DateTime, nullable=True)

    dispatch_seconds = Column(Float, nullable=True)
    pickup_seconds = Column(Float, nullable=True)
    transit_seconds = Column(Float, nullable=True)
    delivery_duration_seconds = Column(Float, nullable=True)

    is_delivered = Column(Boolean, nullable=False, default=False)
    is_failed = Column(Boolean, nullable=False, default=False)
    is_cancelled = Column(Boolean, nullable=False, default=False)
    sla_met_15m = Column(Boolean, nullable=True)

    event_count = Column(Integer, nullable=False, default=0)
    last_event_at = Column(DateTime, nullable=True)

    date_dim = relationship("DimDate", back_populates="deliveries")
    driver_dim = relationship("DimDriver", back_populates="deliveries")


class EtlIngestedEvent(WarehouseBase):
    """
    Tracks ingested Kafka event_ids so reruns/replays never double-count or
    create duplicate star-schema rows.
    """
    __tablename__ = "etl_ingested_events"

    event_id = Column(String(120), primary_key=True)
    topic = Column(String(150), nullable=True)
    event_type = Column(String(100), nullable=False, index=True)
    order_id = Column(String(36), nullable=False, index=True)
    occurred_at = Column(DateTime, nullable=True)
    ingested_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    raw_payload = Column(Text, nullable=True)
