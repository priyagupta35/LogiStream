import uuid
from datetime import datetime
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, EmailStr, Field
from api.models.entities import UserRole, DriverStatus, OrderStatus

# --- Event Envelope ---
class EventEnvelope(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str
    order_id: str
    occurred_at: str = Field(default_factory=lambda: datetime.utcnow().isoformat())
    payload: Dict[str, Any]
    version: str = "1.0"

# --- Auth Schemas ---
class UserCreate(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=6)
    full_name: str
    role: UserRole = UserRole.CUSTOMER

class UserLogin(BaseModel):
    email: EmailStr
    password: str

class UserResponse(BaseModel):
    id: str
    email: str
    full_name: str
    role: UserRole
    is_active: bool
    created_at: datetime

    class Config:
        from_attributes = True

class Token(BaseModel):
    access_token: str
    token_type: str
    user: UserResponse

class TokenPayload(BaseModel):
    sub: Optional[str] = None
    role: Optional[str] = None

# --- Driver Schemas ---
class DriverLocationUpdate(BaseModel):
    driver_id: str
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)

class DriverStatusUpdate(BaseModel):
    status: DriverStatus

class DriverResponse(BaseModel):
    id: str
    user_id: str
    vehicle_type: str
    status: DriverStatus
    current_lat: Optional[float] = None
    current_lng: Optional[float] = None
    last_ping: Optional[datetime] = None

    class Config:
        from_attributes = True

# --- Order Schemas ---
class OrderCreate(BaseModel):
    pickup_address: str
    pickup_lat: float = Field(..., ge=-90.0, le=90.0)
    pickup_lng: float = Field(..., ge=-180.0, le=180.0)
    delivery_address: str
    delivery_lat: float = Field(..., ge=-90.0, le=90.0)
    delivery_lng: float = Field(..., ge=-180.0, le=180.0)
    package_weight_kg: float = 1.0
    package_notes: Optional[str] = None

class DeliveryResponse(BaseModel):
    id: str
    driver_id: str
    assigned_at: datetime
    picked_up_at: Optional[datetime] = None
    delivered_at: Optional[datetime] = None

    class Config:
        from_attributes = True

class OrderResponse(BaseModel):
    id: str
    customer_id: str
    pickup_address: str
    pickup_lat: float
    pickup_lng: float
    delivery_address: str
    delivery_lat: float
    delivery_lng: float
    package_weight_kg: float
    package_notes: Optional[str] = None
    status: OrderStatus
    created_at: datetime
    updated_at: datetime
    delivery: Optional[DeliveryResponse] = None

    class Config:
        from_attributes = True

class OrderStatusUpdate(BaseModel):
    status: OrderStatus
    notes: Optional[str] = None


# --- Analytics Schemas ---
class StageLatencyMetrics(BaseModel):
    avg_dispatch_seconds: Optional[float] = None
    avg_pickup_seconds: Optional[float] = None
    avg_transit_seconds: Optional[float] = None
    avg_fulfillment_seconds: Optional[float] = None
    p50_fulfillment_seconds: Optional[float] = None
    p95_fulfillment_seconds: Optional[float] = None


class FleetSummaryMetrics(BaseModel):
    total_drivers: int
    available_drivers: int
    busy_drivers: int
    offline_drivers: int
    utilization_pct: float


class AnalyticsSummaryResponse(BaseModel):
    total_orders: int
    delivered_orders: int
    in_flight_orders: int
    pending_orders: int
    cancelled_orders: int
    failed_orders: int
    completion_rate_pct: float
    cancellation_rate_pct: float
    sla_target_minutes: float
    sla_compliance_pct: Optional[float] = None
    total_payload_kg: float
    avg_payload_kg: float
    total_route_distance_km: float
    avg_route_distance_km: float
    stage_latency_seconds: StageLatencyMetrics
    fleet: FleetSummaryMetrics


class StatusBreakdownItem(BaseModel):
    status: str
    count: int
    share_pct: float


class FunnelStageItem(BaseModel):
    stage: str
    count: int
    conversion_pct: float


class AnalyticsFunnelResponse(BaseModel):
    total_orders: int
    status_breakdown: List[StatusBreakdownItem]
    lifecycle_conversion: List[FunnelStageItem]


class DriverPerformanceItem(BaseModel):
    driver_id: str
    driver_name: str
    vehicle_type: str
    status: str
    total_assigned: int
    completed_deliveries: int
    completion_rate_pct: float
    total_payload_kg: float
    total_distance_km: float
    avg_pickup_seconds: Optional[float] = None
    avg_delivery_seconds: Optional[float] = None


class TimeseriesBucketItem(BaseModel):
    bucket: str
    orders_created: int
    orders_delivered: int
    orders_cancelled: int
    total_weight_kg: float
    avg_fulfillment_seconds: Optional[float] = None


class HotspotCellItem(BaseModel):
    lat: float
    lng: float
    order_count: int


class DistanceDistribution(BaseModel):
    short_0_to_3km: int
    medium_3_to_10km: int
    long_10km_plus: int


class AnalyticsHotspotsResponse(BaseModel):
    grid_precision_decimals: int
    pickup_hotspots: List[HotspotCellItem]
    delivery_hotspots: List[HotspotCellItem]
    distance_distribution: DistanceDistribution


class PipelineEventCount(BaseModel):
    event_type: str
    count: int


class AnalyticsPipelineResponse(BaseModel):
    total_audit_events: int
    total_processed_idempotency_tokens: int
    event_breakdown: List[PipelineEventCount]


class MeanConfidenceInterval(BaseModel):
    mean: float
    lower: float
    upper: float
    n: int


class ProportionConfidenceInterval(BaseModel):
    rate_pct: float
    lower_pct: float
    upper_pct: float
    n: int


class ProportionZTestResult(BaseModel):
    group_a_pct: float
    group_b_pct: float
    diff_pct_points: float
    z_statistic: float
    p_value: float
    statistically_significant_alpha_05: bool


class WelchTTestResult(BaseModel):
    mean_a: float
    mean_b: float
    diff: float
    t_statistic: float
    p_value: float
    statistically_significant_alpha_05: bool


class OutlierOrderItem(BaseModel):
    order_id: str
    fulfillment_seconds: float
    z_score: float
    route_km: float
    pickup_address: str
    delivery_address: str


class OutlierAnalysisResult(BaseModel):
    q1_seconds: Optional[float] = None
    q3_seconds: Optional[float] = None
    iqr_seconds: Optional[float] = None
    upper_fence_seconds: Optional[float] = None
    outlier_count: int
    outlier_rate_pct: float
    outliers: List[OutlierOrderItem]


class ParetoHubBreachItem(BaseModel):
    pickup_hub: str
    delivered_orders: int
    sla_breaches: int
    breach_rate_pct: float
    share_of_total_breaches_pct: float
    cumulative_breach_share_pct: float


class EtaRegressionModelResult(BaseModel):
    sample_size: int
    intercept_seconds: float
    coef_per_km_seconds: float
    coef_per_kg_seconds: float
    coef_peak_hour_penalty_seconds: float
    r_squared: float
    mae_seconds: float


class AnalyticsInsightsResponse(BaseModel):
    sla_target_minutes: float
    delivered_sample_size: int
    fulfillment_confidence_interval_95: Optional[MeanConfidenceInterval] = None
    sla_compliance_confidence_interval_95: Optional[ProportionConfidenceInterval] = None
    peak_vs_offpeak_sla_z_test: Optional[ProportionZTestResult] = None
    peak_vs_offpeak_latency_t_test: Optional[WelchTTestResult] = None
    outlier_analysis: OutlierAnalysisResult
    pareto_breaches_by_hub: List[ParetoHubBreachItem]
    eta_regression_model: Optional[EtaRegressionModelResult] = None
