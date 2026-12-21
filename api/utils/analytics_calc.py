"""
Pure analytics calculation helpers for LogiStream.

Kept free of database/framework dependencies so core logistics KPIs,
latency percentiles, SLA compliance, driver performance, and spatial
hotspot aggregations remain deterministic and independently unit-testable.
"""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple


TERMINAL_FAILURE_STATUSES = {"CANCELLED", "FAILED"}
IN_FLIGHT_STATUSES = {"ASSIGNED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY"}


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two lat/lng points."""
    earth_radius_km = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlng / 2) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return earth_radius_km * c


def percentile(values: List[float], pct: float) -> Optional[float]:
    """Compute linear-interpolated percentile (0-100) for a non-empty numeric list."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 2)
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = int(math.floor(rank))
    high = int(math.ceil(rank))
    if low == high:
        return round(ordered[low], 2)
    frac = rank - low
    val = ordered[low] + frac * (ordered[high] - ordered[low])
    return round(val, 2)


def _safe_mean(values: List[float]) -> Optional[float]:
    if not values:
        return None
    return round(sum(values) / len(values), 2)


def _seconds_between(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    if not start or not end:
        return None
    delta = (end - start).total_seconds()
    return delta if delta >= 0 else None


def _status_str(status_val: Any) -> str:
    return status_val.value if hasattr(status_val, "value") else str(status_val)


def compute_summary_metrics(
    orders: Iterable[Dict[str, Any]],
    drivers: Iterable[Dict[str, Any]],
    sla_minutes: float = 15.0,
) -> Dict[str, Any]:
    """
    Compute top-level operational, SLA, and stage-latency metrics.

    Each order dict expects:
      status, package_weight_kg, pickup_lat, pickup_lng, delivery_lat, delivery_lng,
      created_at, assigned_at (optional), picked_up_at (optional), delivered_at (optional)
    """
    orders_list = list(orders)
    drivers_list = list(drivers)

    total_orders = len(orders_list)
    delivered_count = 0
    cancelled_count = 0
    failed_count = 0
    in_flight_count = 0
    created_only_count = 0

    weights: List[float] = []
    distances_km: List[float] = []

    dispatch_secs: List[float] = []
    pickup_secs: List[float] = []
    transit_secs: List[float] = []
    fulfillment_secs: List[float] = []

    sla_threshold_secs = sla_minutes * 60.0
    sla_met_count = 0

    for o in orders_list:
        st = _status_str(o.get("status", ""))
        if st == "DELIVERED":
            delivered_count += 1
        elif st == "CANCELLED":
            cancelled_count += 1
        elif st == "FAILED":
            failed_count += 1
        elif st in IN_FLIGHT_STATUSES:
            in_flight_count += 1
        elif st == "CREATED":
            created_only_count += 1

        weight = o.get("package_weight_kg")
        if weight is not None:
            weights.append(float(weight))

        p_lat, p_lng = o.get("pickup_lat"), o.get("pickup_lng")
        d_lat, d_lng = o.get("delivery_lat"), o.get("delivery_lng")
        if None not in (p_lat, p_lng, d_lat, d_lng):
            distances_km.append(haversine_km(p_lat, p_lng, d_lat, d_lng))

        created_at = o.get("created_at")
        assigned_at = o.get("assigned_at")
        picked_up_at = o.get("picked_up_at")
        delivered_at = o.get("delivered_at")

        d_sec = _seconds_between(created_at, assigned_at)
        if d_sec is not None:
            dispatch_secs.append(d_sec)

        p_sec = _seconds_between(assigned_at, picked_up_at)
        if p_sec is not None:
            pickup_secs.append(p_sec)

        t_sec = _seconds_between(picked_up_at, delivered_at)
        if t_sec is not None:
            transit_secs.append(t_sec)

        e2e_sec = _seconds_between(created_at, delivered_at)
        if e2e_sec is not None:
            fulfillment_secs.append(e2e_sec)
            if e2e_sec <= sla_threshold_secs:
                sla_met_count += 1

    total_drivers = len(drivers_list)
    available_drivers = sum(1 for d in drivers_list if _status_str(d.get("status", "")) == "AVAILABLE")
    busy_drivers = sum(1 for d in drivers_list if _status_str(d.get("status", "")) == "BUSY")
    offline_drivers = max(0, total_drivers - available_drivers - busy_drivers)

    completion_rate = round((delivered_count / total_orders) * 100.0, 2) if total_orders else 0.0
    cancellation_rate = round((cancelled_count / total_orders) * 100.0, 2) if total_orders else 0.0
    sla_compliance_rate = (
        round((sla_met_count / len(fulfillment_secs)) * 100.0, 2)
        if fulfillment_secs
        else None
    )
    fleet_utilization = round((busy_drivers / total_drivers) * 100.0, 2) if total_drivers else 0.0

    return {
        "total_orders": total_orders,
        "delivered_orders": delivered_count,
        "in_flight_orders": in_flight_count,
        "pending_orders": created_only_count,
        "cancelled_orders": cancelled_count,
        "failed_orders": failed_count,
        "completion_rate_pct": completion_rate,
        "cancellation_rate_pct": cancellation_rate,
        "sla_target_minutes": sla_minutes,
        "sla_compliance_pct": sla_compliance_rate,
        "total_payload_kg": round(sum(weights), 2),
        "avg_payload_kg": _safe_mean(weights) or 0.0,
        "total_route_distance_km": round(sum(distances_km), 2),
        "avg_route_distance_km": _safe_mean(distances_km) or 0.0,
        "stage_latency_seconds": {
            "avg_dispatch_seconds": _safe_mean(dispatch_secs),
            "avg_pickup_seconds": _safe_mean(pickup_secs),
            "avg_transit_seconds": _safe_mean(transit_secs),
            "avg_fulfillment_seconds": _safe_mean(fulfillment_secs),
            "p50_fulfillment_seconds": percentile(fulfillment_secs, 50),
            "p95_fulfillment_seconds": percentile(fulfillment_secs, 95),
        },
        "fleet": {
            "total_drivers": total_drivers,
            "available_drivers": available_drivers,
            "busy_drivers": busy_drivers,
            "offline_drivers": offline_drivers,
            "utilization_pct": fleet_utilization,
        },
    }


def compute_funnel_metrics(orders: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute status distribution and lifecycle progression funnel."""
    ordered_stages = [
        "CREATED",
        "ASSIGNED",
        "PICKED_UP",
        "IN_TRANSIT",
        "OUT_FOR_DELIVERY",
        "DELIVERED",
        "CANCELLED",
        "FAILED",
    ]
    counts: Dict[str, int] = {stage: 0 for stage in ordered_stages}
    orders_list = list(orders)

    for o in orders_list:
        st = _status_str(o.get("status", "CREATED"))
        counts[st] = counts.get(st, 0) + 1

    total = len(orders_list)
    reached_assigned = sum(
        1
        for o in orders_list
        if o.get("assigned_at") is not None
        or _status_str(o.get("status", "")) in {"ASSIGNED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"}
    )
    reached_picked_up = sum(
        1
        for o in orders_list
        if o.get("picked_up_at") is not None
        or _status_str(o.get("status", "")) in {"PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"}
    )
    reached_delivered = counts.get("DELIVERED", 0)

    return {
        "total_orders": total,
        "status_breakdown": [
            {
                "status": st,
                "count": counts[st],
                "share_pct": round((counts[st] / total) * 100.0, 2) if total else 0.0,
            }
            for st in ordered_stages
        ],
        "lifecycle_conversion": [
            {"stage": "OrderCreated", "count": total, "conversion_pct": 100.0 if total else 0.0},
            {
                "stage": "DriverAssigned",
                "count": reached_assigned,
                "conversion_pct": round((reached_assigned / total) * 100.0, 2) if total else 0.0,
            },
            {
                "stage": "OrderPickedUp",
                "count": reached_picked_up,
                "conversion_pct": round((reached_picked_up / total) * 100.0, 2) if total else 0.0,
            },
            {
                "stage": "OrderDelivered",
                "count": reached_delivered,
                "conversion_pct": round((reached_delivered / total) * 100.0, 2) if total else 0.0,
            },
        ],
    }


def compute_driver_leaderboard(
    drivers: Iterable[Dict[str, Any]],
    deliveries: Iterable[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Aggregate performance metrics per driver.

    Each driver dict expects: id, full_name (optional), vehicle_type, status
    Each delivery dict expects:
      driver_id, order_status, package_weight_kg,
      pickup_lat, pickup_lng, delivery_lat, delivery_lng,
      assigned_at, picked_up_at, delivered_at
    """
    by_driver: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for item in deliveries:
        did = item.get("driver_id")
        if did:
            by_driver[did].append(item)

    leaderboard: List[Dict[str, Any]] = []
    for drv in drivers:
        did = drv["id"]
        items = by_driver.get(did, [])
        total_assigned = len(items)
        completed = [i for i in items if _status_str(i.get("order_status", "")) == "DELIVERED"]
        completed_count = len(completed)

        total_weight = sum(float(i.get("package_weight_kg") or 0.0) for i in completed)
        total_km = 0.0
        pickup_durations: List[float] = []
        delivery_durations: List[float] = []

        for i in items:
            p_sec = _seconds_between(i.get("assigned_at"), i.get("picked_up_at"))
            if p_sec is not None:
                pickup_durations.append(p_sec)

        for i in completed:
            if None not in (
                i.get("pickup_lat"),
                i.get("pickup_lng"),
                i.get("delivery_lat"),
                i.get("delivery_lng"),
            ):
                total_km += haversine_km(
                    i["pickup_lat"], i["pickup_lng"], i["delivery_lat"], i["delivery_lng"]
                )
            d_sec = _seconds_between(i.get("assigned_at"), i.get("delivered_at"))
            if d_sec is not None:
                delivery_durations.append(d_sec)

        leaderboard.append(
            {
                "driver_id": did,
                "driver_name": drv.get("full_name") or f"Driver {did[:6]}",
                "vehicle_type": drv.get("vehicle_type", "Unknown"),
                "status": _status_str(drv.get("status", "OFFLINE")),
                "total_assigned": total_assigned,
                "completed_deliveries": completed_count,
                "completion_rate_pct": (
                    round((completed_count / total_assigned) * 100.0, 2)
                    if total_assigned
                    else 0.0
                ),
                "total_payload_kg": round(total_weight, 2),
                "total_distance_km": round(total_km, 2),
                "avg_pickup_seconds": _safe_mean(pickup_durations),
                "avg_delivery_seconds": _safe_mean(delivery_durations),
            }
        )

    leaderboard.sort(
        key=lambda row: (row["completed_deliveries"], row["total_assigned"], row["total_distance_km"]),
        reverse=True,
    )
    return leaderboard


def compute_timeseries_metrics(
    orders: Iterable[Dict[str, Any]],
    granularity: str = "hour",
) -> List[Dict[str, Any]]:
    """
    Group orders into chronological buckets ('hour' or 'day') to track demand
    throughput, delivery completions, payload volume, and fulfillment speed.
    """
    fmt = "%Y-%m-%d %H:00" if granularity == "hour" else "%Y-%m-%d"
    buckets: Dict[str, Dict[str, Any]] = {}

    for o in orders:
        created_at = o.get("created_at")
        if not created_at:
            continue
        key = created_at.strftime(fmt)
        if key not in buckets:
            buckets[key] = {
                "bucket": key,
                "orders_created": 0,
                "orders_delivered": 0,
                "orders_cancelled": 0,
                "total_weight_kg": 0.0,
                "_fulfillment_secs": [],
            }
        entry = buckets[key]
        entry["orders_created"] += 1
        entry["total_weight_kg"] += float(o.get("package_weight_kg") or 0.0)

        st = _status_str(o.get("status", ""))
        if st == "DELIVERED":
            entry["orders_delivered"] += 1
            e2e = _seconds_between(created_at, o.get("delivered_at"))
            if e2e is not None:
                entry["_fulfillment_secs"].append(e2e)
        elif st == "CANCELLED":
            entry["orders_cancelled"] += 1

    results: List[Dict[str, Any]] = []
    for key in sorted(buckets.keys()):
        b = buckets[key]
        results.append(
            {
                "bucket": b["bucket"],
                "orders_created": b["orders_created"],
                "orders_delivered": b["orders_delivered"],
                "orders_cancelled": b["orders_cancelled"],
                "total_weight_kg": round(b["total_weight_kg"], 2),
                "avg_fulfillment_seconds": _safe_mean(b["_fulfillment_secs"]),
            }
        )
    return results


def compute_spatial_hotspots(
    orders: Iterable[Dict[str, Any]],
    precision: int = 2,
) -> Dict[str, Any]:
    """
    Aggregate pickup and delivery coordinates into grid cells (rounded lat/lng)
    and compute distance distribution buckets.
    """
    pickup_cells: Dict[Tuple[float, float], int] = defaultdict(int)
    delivery_cells: Dict[Tuple[float, float], int] = defaultdict(int)
    distance_bands = {
        "short_0_to_3km": 0,
        "medium_3_to_10km": 0,
        "long_10km_plus": 0,
    }

    for o in orders:
        p_lat, p_lng = o.get("pickup_lat"), o.get("pickup_lng")
        d_lat, d_lng = o.get("delivery_lat"), o.get("delivery_lng")
        if p_lat is not None and p_lng is not None:
            pickup_cells[(round(float(p_lat), precision), round(float(p_lng), precision))] += 1
        if d_lat is not None and d_lng is not None:
            delivery_cells[(round(float(d_lat), precision), round(float(d_lng), precision))] += 1
        if None not in (p_lat, p_lng, d_lat, d_lng):
            dist = haversine_km(p_lat, p_lng, d_lat, d_lng)
            if dist < 3.0:
                distance_bands["short_0_to_3km"] += 1
            elif dist < 10.0:
                distance_bands["medium_3_to_10km"] += 1
            else:
                distance_bands["long_10km_plus"] += 1

    def _format_cells(cells: Dict[Tuple[float, float], int]) -> List[Dict[str, Any]]:
        formatted = [
            {"lat": lat, "lng": lng, "order_count": cnt}
            for (lat, lng), cnt in cells.items()
        ]
        formatted.sort(key=lambda x: x["order_count"], reverse=True)
        return formatted

    return {
        "grid_precision_decimals": precision,
        "pickup_hotspots": _format_cells(pickup_cells),
        "delivery_hotspots": _format_cells(delivery_cells),
        "distance_distribution": distance_bands,
    }


def _normal_two_tailed_p_value(z_stat: float) -> float:
    """Two-tailed p-value from standard normal CDF using complementary error function."""
    return round(math.erfc(abs(z_stat) / math.sqrt(2.0)), 6)


def confidence_interval_mean(values: List[float], z_score: float = 1.96) -> Optional[Dict[str, float]]:
    """Compute mean and 95% confidence interval for a numeric sample."""
    n = len(values)
    if n == 0:
        return None
    mean_val = sum(values) / n
    if n == 1:
        return {"mean": round(mean_val, 2), "lower": round(mean_val, 2), "upper": round(mean_val, 2), "n": 1}
    variance = sum((x - mean_val) ** 2 for x in values) / (n - 1)
    se = math.sqrt(variance / n)
    margin = z_score * se
    return {
        "mean": round(mean_val, 2),
        "lower": round(mean_val - margin, 2),
        "upper": round(mean_val + margin, 2),
        "n": n,
    }


def proportion_confidence_interval(successes: int, total: int, z_score: float = 1.96) -> Optional[Dict[str, float]]:
    """Compute Wilson-style or Wald 95% confidence interval (in %) for a proportion."""
    if total <= 0:
        return None
    p = successes / total
    se = math.sqrt((p * (1.0 - p)) / total)
    margin = z_score * se
    return {
        "rate_pct": round(p * 100.0, 2),
        "lower_pct": round(max(0.0, (p - margin) * 100.0), 2),
        "upper_pct": round(min(100.0, (p + margin) * 100.0), 2),
        "n": total,
    }


def two_proportion_z_test(s1: int, n1: int, s2: int, n2: int) -> Optional[Dict[str, Any]]:
    """Two-sample z-test comparing proportions (e.g., Peak vs. Off-Peak SLA compliance)."""
    if n1 == 0 or n2 == 0:
        return None
    p1 = s1 / n1
    p2 = s2 / n2
    pooled = (s1 + s2) / (n1 + n2)
    denom = math.sqrt(pooled * (1.0 - pooled) * (1.0 / n1 + 1.0 / n2))
    if denom == 0:
        return {
            "group_a_pct": round(p1 * 100.0, 2),
            "group_b_pct": round(p2 * 100.0, 2),
            "diff_pct_points": round((p1 - p2) * 100.0, 2),
            "z_statistic": 0.0,
            "p_value": 1.0,
            "statistically_significant_alpha_05": False,
        }
    z = (p1 - p2) / denom
    p_val = _normal_two_tailed_p_value(z)
    return {
        "group_a_pct": round(p1 * 100.0, 2),
        "group_b_pct": round(p2 * 100.0, 2),
        "diff_pct_points": round((p1 - p2) * 100.0, 2),
        "z_statistic": round(z, 3),
        "p_value": p_val,
        "statistically_significant_alpha_05": p_val < 0.05,
    }


def welch_t_test(sample_a: List[float], sample_b: List[float]) -> Optional[Dict[str, Any]]:
    """Welch's two-sample test comparing means (normal approximation p-value)."""
    n1, n2 = len(sample_a), len(sample_b)
    if n1 < 2 or n2 < 2:
        return None
    m1 = sum(sample_a) / n1
    m2 = sum(sample_b) / n2
    v1 = sum((x - m1) ** 2 for x in sample_a) / (n1 - 1)
    v2 = sum((x - m2) ** 2 for x in sample_b) / (n2 - 1)
    se = math.sqrt(v1 / n1 + v2 / n2)
    if se == 0:
        return {
            "mean_a": round(m1, 2),
            "mean_b": round(m2, 2),
            "diff": round(m1 - m2, 2),
            "t_statistic": 0.0,
            "p_value": 1.0,
            "statistically_significant_alpha_05": False,
        }
    t_stat = (m1 - m2) / se
    p_val = _normal_two_tailed_p_value(t_stat)
    return {
        "mean_a": round(m1, 2),
        "mean_b": round(m2, 2),
        "diff": round(m1 - m2, 2),
        "t_statistic": round(t_stat, 3),
        "p_value": p_val,
        "statistically_significant_alpha_05": p_val < 0.05,
    }


def detect_outliers_iqr(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Detect fulfillment-time outliers using the IQR rule (Q3 + 1.5 * IQR) and Z-score (> 2.0).
    Each record expects: order_id, fulfillment_seconds, route_km, pickup_address, delivery_address.
    """
    valid = [r for r in records if r.get("fulfillment_seconds") is not None]
    durations = [float(r["fulfillment_seconds"]) for r in valid]
    if len(durations) < 4:
        return {
            "q1_seconds": None,
            "q3_seconds": None,
            "iqr_seconds": None,
            "upper_fence_seconds": None,
            "outlier_count": 0,
            "outlier_rate_pct": 0.0,
            "outliers": [],
        }

    q1 = percentile(durations, 25) or 0.0
    q3 = percentile(durations, 75) or 0.0
    iqr = round(q3 - q1, 2)
    upper_fence = round(q3 + 1.5 * iqr, 2)

    mean_d = sum(durations) / len(durations)
    std_d = math.sqrt(sum((d - mean_d) ** 2 for d in durations) / (len(durations) - 1))

    outliers = []
    for r in valid:
        dur = float(r["fulfillment_seconds"])
        z = (dur - mean_d) / std_d if std_d > 0 else 0.0
        if dur > upper_fence or z > 2.0:
            outliers.append(
                {
                    "order_id": r.get("order_id", ""),
                    "fulfillment_seconds": round(dur, 2),
                    "z_score": round(z, 2),
                    "route_km": round(float(r.get("route_km") or 0.0), 2),
                    "pickup_address": r.get("pickup_address", ""),
                    "delivery_address": r.get("delivery_address", ""),
                }
            )
    outliers.sort(key=lambda x: x["fulfillment_seconds"], reverse=True)

    return {
        "q1_seconds": q1,
        "q3_seconds": q3,
        "iqr_seconds": iqr,
        "upper_fence_seconds": upper_fence,
        "outlier_count": len(outliers),
        "outlier_rate_pct": round((len(outliers) / len(valid)) * 100.0, 2),
        "outliers": outliers[:20],
    }


def compute_pareto_breaches(records: List[Dict[str, Any]], sla_minutes: float = 15.0) -> List[Dict[str, Any]]:
    """
    Pareto (80/20) root-cause breakdown of SLA breaches by pickup hub.
    """
    sla_secs = sla_minutes * 60.0
    breach_counts: Dict[str, int] = defaultdict(int)
    total_counts: Dict[str, int] = defaultdict(int)

    for r in records:
        dur = r.get("fulfillment_seconds")
        if dur is None:
            continue
        hub = r.get("pickup_address") or "Unknown Hub"
        total_counts[hub] += 1
        if dur > sla_secs:
            breach_counts[hub] += 1

    total_breaches = sum(breach_counts.values())
    rows = []
    for hub, total in total_counts.items():
        b = breach_counts.get(hub, 0)
        rows.append(
            {
                "pickup_hub": hub,
                "delivered_orders": total,
                "sla_breaches": b,
                "breach_rate_pct": round((b / total) * 100.0, 2) if total else 0.0,
                "share_of_total_breaches_pct": round((b / total_breaches) * 100.0, 2) if total_breaches else 0.0,
            }
        )

    rows.sort(key=lambda x: x["sla_breaches"], reverse=True)
    cumulative = 0.0
    for row in rows:
        cumulative = round(min(100.0, cumulative + row["share_of_total_breaches_pct"]), 2)
        row["cumulative_breach_share_pct"] = cumulative
    return rows


def _solve_linear_system(matrix: List[List[float]], rhs: List[float]) -> Optional[List[float]]:
    """Gaussian elimination with partial pivoting for small dense systems."""
    n = len(rhs)
    aug = [row[:] + [rhs[i]] for i, row in enumerate(matrix)]
    for col in range(n):
        pivot_row = max(range(col, n), key=lambda r: abs(aug[r][col]))
        if abs(aug[pivot_row][col]) < 1e-10:
            return None
        aug[col], aug[pivot_row] = aug[pivot_row], aug[col]
        pivot = aug[col][col]
        for j in range(col, n + 1):
            aug[col][j] /= pivot
        for r in range(n):
            if r != col and aug[r][col] != 0:
                factor = aug[r][col]
                for j in range(col, n + 1):
                    aug[r][j] -= factor * aug[col][j]
    return [aug[i][n] for i in range(n)]


def fit_eta_ols_model(records: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """
    Fit an Ordinary Least Squares (OLS) regression predicting fulfillment_seconds from:
      [1 (intercept), route_km, package_weight_kg, is_peak_hour (0/1)]
    Returns model coefficients, R^2, and Mean Absolute Error (MAE).
    """
    samples = [r for r in records if r.get("fulfillment_seconds") is not None]
    if len(samples) < 8:
        return None

    x_rows: List[List[float]] = []
    y_vals: List[float] = []
    for r in samples:
        x_rows.append(
            [
                1.0,
                float(r.get("route_km") or 0.0),
                float(r.get("package_weight_kg") or 0.0),
                1.0 if r.get("is_peak_hour") else 0.0,
            ]
        )
        y_vals.append(float(r["fulfillment_seconds"]))

    p = 4
    xtx = [[0.0] * p for _ in range(p)]
    xty = [0.0] * p
    for row, y in zip(x_rows, y_vals):
        for i in range(p):
            xty[i] += row[i] * y
            for j in range(p):
                xtx[i][j] += row[i] * row[j]

    beta = _solve_linear_system(xtx, xty)
    if beta is None:
        return None

    preds = [sum(b * x for b, x in zip(beta, row)) for row in x_rows]
    y_mean = sum(y_vals) / len(y_vals)
    ss_tot = sum((y - y_mean) ** 2 for y in y_vals)
    ss_res = sum((y - y_hat) ** 2 for y, y_hat in zip(y_vals, preds))
    mae = sum(abs(y - y_hat) for y, y_hat in zip(y_vals, preds)) / len(y_vals)
    r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 0 else 0.0

    return {
        "sample_size": len(samples),
        "intercept_seconds": round(beta[0], 2),
        "coef_per_km_seconds": round(beta[1], 2),
        "coef_per_kg_seconds": round(beta[2], 2),
        "coef_peak_hour_penalty_seconds": round(beta[3], 2),
        "r_squared": round(max(0.0, min(1.0, r_squared)), 4),
        "mae_seconds": round(mae, 2),
    }


def compute_statistical_insights(
    orders: Iterable[Dict[str, Any]],
    sla_minutes: float = 15.0,
) -> Dict[str, Any]:
    """
    Compute inferential statistics, hypothesis tests, outlier detection,
    Pareto SLA breach analysis, and OLS ETA regression for delivered orders.
    """
    sla_secs = sla_minutes * 60.0
    enriched: List[Dict[str, Any]] = []

    for o in orders:
        created_at = o.get("created_at")
        delivered_at = o.get("delivered_at")
        e2e = _seconds_between(created_at, delivered_at) if _status_str(o.get("status", "")) == "DELIVERED" else None
        if e2e is None:
            continue

        p_lat, p_lng = o.get("pickup_lat"), o.get("pickup_lng")
        d_lat, d_lng = o.get("delivery_lat"), o.get("delivery_lng")
        dist = haversine_km(p_lat, p_lng, d_lat, d_lng) if None not in (p_lat, p_lng, d_lat, d_lng) else 0.0
        is_peak = (12 <= created_at.hour <= 14) or (18 <= created_at.hour <= 21) if created_at else False

        enriched.append(
            {
                "order_id": o.get("id", ""),
                "pickup_address": o.get("pickup_address", "Unknown Hub"),
                "delivery_address": o.get("delivery_address", "Unknown Destination"),
                "package_weight_kg": float(o.get("package_weight_kg") or 0.0),
                "route_km": dist,
                "is_peak_hour": is_peak,
                "fulfillment_seconds": e2e,
                "sla_met": e2e <= sla_secs,
            }
        )

    all_durations = [r["fulfillment_seconds"] for r in enriched]
    all_sla_met = sum(1 for r in enriched if r["sla_met"])

    peak_rows = [r for r in enriched if r["is_peak_hour"]]
    offpeak_rows = [r for r in enriched if not r["is_peak_hour"]]

    peak_sla_test = two_proportion_z_test(
        sum(1 for r in peak_rows if r["sla_met"]),
        len(peak_rows),
        sum(1 for r in offpeak_rows if r["sla_met"]),
        len(offpeak_rows),
    )
    peak_latency_test = welch_t_test(
        [r["fulfillment_seconds"] for r in peak_rows],
        [r["fulfillment_seconds"] for r in offpeak_rows],
    )

    return {
        "sla_target_minutes": sla_minutes,
        "delivered_sample_size": len(enriched),
        "fulfillment_confidence_interval_95": confidence_interval_mean(all_durations),
        "sla_compliance_confidence_interval_95": proportion_confidence_interval(all_sla_met, len(enriched)),
        "peak_vs_offpeak_sla_z_test": peak_sla_test,
        "peak_vs_offpeak_latency_t_test": peak_latency_test,
        "outlier_analysis": detect_outliers_iqr(enriched),
        "pareto_breaches_by_hub": compute_pareto_breaches(enriched, sla_minutes=sla_minutes),
        "eta_regression_model": fit_eta_ols_model(enriched),
    }
