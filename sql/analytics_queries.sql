-- ============================================================================
-- LogiStream: PostgreSQL Operational & SLA Analytics Query Pack
-- Target Schema: orders, deliveries, drivers, users, delivery_events, processed_events
-- ============================================================================

-- 1. Executive SLA Compliance & Stage-Latency Summary (CTEs + Percentile)
--    Computes dispatch, pickup, transit, and end-to-end fulfillment metrics
--    including P50 (median) and P95 tail latency against a 15-minute SLA.
WITH order_timings AS (
    SELECT
        o.id AS order_id,
        o.status,
        o.package_weight_kg,
        o.created_at,
        d.assigned_at,
        d.picked_up_at,
        d.delivered_at,
        EXTRACT(EPOCH FROM (d.assigned_at - o.created_at))   AS dispatch_seconds,
        EXTRACT(EPOCH FROM (d.picked_up_at - d.assigned_at)) AS pickup_seconds,
        EXTRACT(EPOCH FROM (d.delivered_at - d.picked_up_at)) AS transit_seconds,
        EXTRACT(EPOCH FROM (d.delivered_at - o.created_at))  AS fulfillment_seconds
    FROM orders o
    LEFT JOIN deliveries d ON d.order_id = o.id
)
SELECT
    COUNT(*)                                                                  AS total_orders,
    COUNT(*) FILTER (WHERE status = 'DELIVERED')                              AS delivered_orders,
    COUNT(*) FILTER (WHERE status = 'CANCELLED')                              AS cancelled_orders,
    ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'DELIVERED') / NULLIF(COUNT(*), 0), 2) AS completion_rate_pct,
    ROUND(AVG(dispatch_seconds)::NUMERIC, 2)                                  AS avg_dispatch_sec,
    ROUND(AVG(pickup_seconds)::NUMERIC, 2)                                    AS avg_pickup_sec,
    ROUND(AVG(transit_seconds)::NUMERIC, 2)                                   AS avg_transit_sec,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY fulfillment_seconds)::NUMERIC, 2) AS p50_fulfillment_sec,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY fulfillment_seconds)::NUMERIC, 2) AS p95_fulfillment_sec,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE status = 'DELIVERED' AND fulfillment_seconds <= 900)
        / NULLIF(COUNT(*) FILTER (WHERE status = 'DELIVERED'), 0),
        2
    )                                                                         AS sla_compliance_15m_pct
FROM order_timings;


-- 2. Hourly Order Throughput, SLA Breach Rate & Rolling 3-Hour Moving Avg
--    Demonstrates DATE_TRUNC bucketing and Window Functions (AVG OVER ROWS).
WITH hourly_stats AS (
    SELECT
        DATE_TRUNC('hour', o.created_at) AS hour_bucket,
        COUNT(*)                         AS orders_created,
        COUNT(*) FILTER (WHERE o.status = 'DELIVERED') AS orders_delivered,
        COUNT(*) FILTER (
            WHERE o.status = 'DELIVERED'
              AND EXTRACT(EPOCH FROM (d.delivered_at - o.created_at)) > 900
        )                                AS sla_breaches,
        ROUND(SUM(o.package_weight_kg)::NUMERIC, 2) AS total_payload_kg
    FROM orders o
    LEFT JOIN deliveries d ON d.order_id = o.id
    GROUP BY DATE_TRUNC('hour', o.created_at)
)
SELECT
    hour_bucket,
    orders_created,
    orders_delivered,
    sla_breaches,
    total_payload_kg,
    ROUND(
        AVG(orders_created) OVER (
            ORDER BY hour_bucket
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    ) AS rolling_3h_avg_orders,
    LAG(orders_created) OVER (ORDER BY hour_bucket) AS prev_hour_orders
FROM hourly_stats
ORDER BY hour_bucket;


-- 3. Driver Fleet Performance Leaderboard (Window Ranking + Haversine Distance)
--    Ranks drivers by completed deliveries and fulfillment speed.
WITH driver_deliveries AS (
    SELECT
        drv.id AS driver_id,
        u.full_name AS driver_name,
        drv.vehicle_type,
        drv.status AS current_status,
        o.status AS order_status,
        o.package_weight_kg,
        EXTRACT(EPOCH FROM (d.picked_up_at - d.assigned_at)) AS pickup_seconds,
        EXTRACT(EPOCH FROM (d.delivered_at - d.assigned_at)) AS delivery_seconds,
        (
            6371.0 * 2 * ASIN(SQRT(
                POWER(SIN(RADIANS(o.delivery_lat - o.pickup_lat) / 2), 2) +
                COS(RADIANS(o.pickup_lat)) * COS(RADIANS(o.delivery_lat)) *
                POWER(SIN(RADIANS(o.delivery_lng - o.pickup_lng) / 2), 2)
            ))
        ) AS route_km
    FROM drivers drv
    JOIN users u ON u.id = drv.user_id
    LEFT JOIN deliveries d ON d.driver_id = drv.id
    LEFT JOIN orders o ON o.id = d.order_id
),
driver_agg AS (
    SELECT
        driver_id,
        driver_name,
        vehicle_type,
        current_status,
        COUNT(order_status)                                    AS total_assigned,
        COUNT(*) FILTER (WHERE order_status = 'DELIVERED')     AS completed_deliveries,
        ROUND(COALESCE(SUM(package_weight_kg) FILTER (WHERE order_status = 'DELIVERED'), 0)::NUMERIC, 2) AS delivered_payload_kg,
        ROUND(COALESCE(SUM(route_km) FILTER (WHERE order_status = 'DELIVERED'), 0)::NUMERIC, 2) AS total_distance_km,
        ROUND(AVG(pickup_seconds)::NUMERIC, 2)                 AS avg_pickup_sec,
        ROUND(AVG(delivery_seconds) FILTER (WHERE order_status = 'DELIVERED')::NUMERIC, 2) AS avg_delivery_sec
    FROM driver_deliveries
    GROUP BY driver_id, driver_name, vehicle_type, current_status
)
SELECT
    DENSE_RANK() OVER (ORDER BY completed_deliveries DESC, avg_delivery_sec ASC NULLS LAST) AS performance_rank,
    driver_name,
    vehicle_type,
    current_status,
    total_assigned,
    completed_deliveries,
    ROUND(100.0 * completed_deliveries / NULLIF(total_assigned, 0), 2) AS completion_rate_pct,
    delivered_payload_kg,
    total_distance_km,
    avg_pickup_sec,
    avg_delivery_sec
FROM driver_agg
ORDER BY performance_rank, driver_name;


-- 4. Order Lifecycle Conversion Funnel
--    Measures drop-off from OrderCreated through DriverAssigned, PickedUp, and Delivered.
WITH funnel_flags AS (
    SELECT
        o.id,
        1 AS is_created,
        CASE WHEN d.assigned_at IS NOT NULL OR o.status IN ('ASSIGNED','PICKED_UP','IN_TRANSIT','OUT_FOR_DELIVERY','DELIVERED') THEN 1 ELSE 0 END AS is_assigned,
        CASE WHEN d.picked_up_at IS NOT NULL OR o.status IN ('PICKED_UP','IN_TRANSIT','OUT_FOR_DELIVERY','DELIVERED') THEN 1 ELSE 0 END AS is_picked_up,
        CASE WHEN o.status = 'DELIVERED' THEN 1 ELSE 0 END AS is_delivered
    FROM orders o
    LEFT JOIN deliveries d ON d.order_id = o.id
)
SELECT
    SUM(is_created)   AS stage_1_created,
    SUM(is_assigned)  AS stage_2_assigned,
    SUM(is_picked_up) AS stage_3_picked_up,
    SUM(is_delivered) AS stage_4_delivered,
    ROUND(100.0 * SUM(is_assigned)  / NULLIF(SUM(is_created), 0), 2) AS pct_assigned,
    ROUND(100.0 * SUM(is_picked_up) / NULLIF(SUM(is_created), 0), 2) AS pct_picked_up,
    ROUND(100.0 * SUM(is_delivered) / NULLIF(SUM(is_created), 0), 2) AS pct_delivered
FROM funnel_flags;


-- 5. Spatial Supply-Demand Hotspot Grid (~1.1 km precision at 2 decimal places)
--    Identifies high-demand pickup zones vs. drop-off sinks for driver pre-staging.
WITH pickup_zones AS (
    SELECT ROUND(pickup_lat::NUMERIC, 2) AS zone_lat, ROUND(pickup_lng::NUMERIC, 2) AS zone_lng, COUNT(*) AS pickups
    FROM orders
    GROUP BY 1, 2
),
delivery_zones AS (
    SELECT ROUND(delivery_lat::NUMERIC, 2) AS zone_lat, ROUND(delivery_lng::NUMERIC, 2) AS zone_lng, COUNT(*) AS dropoffs
    FROM orders
    GROUP BY 1, 2
)
SELECT
    COALESCE(p.zone_lat, d.zone_lat) AS zone_lat,
    COALESCE(p.zone_lng, d.zone_lng) AS zone_lng,
    COALESCE(p.pickups, 0)           AS pickup_demand,
    COALESCE(d.dropoffs, 0)          AS delivery_dropoffs,
    COALESCE(p.pickups, 0) - COALESCE(d.dropoffs, 0) AS net_fleet_outflow
FROM pickup_zones p
FULL OUTER JOIN delivery_zones d
    ON p.zone_lat = d.zone_lat AND p.zone_lng = d.zone_lng
ORDER BY (COALESCE(p.pickups, 0) + COALESCE(d.dropoffs, 0)) DESC
LIMIT 20;


-- 6. Bottleneck Root-Cause by Distance Band & Peak Hour Flag
--    Segments SLA compliance across short/medium/long routes and peak hours (12-14, 18-21).
WITH enriched_orders AS (
    SELECT
        o.id,
        o.status,
        EXTRACT(HOUR FROM o.created_at) AS order_hour,
        (
            6371.0 * 2 * ASIN(SQRT(
                POWER(SIN(RADIANS(o.delivery_lat - o.pickup_lat) / 2), 2) +
                COS(RADIANS(o.pickup_lat)) * COS(RADIANS(o.delivery_lat)) *
                POWER(SIN(RADIANS(o.delivery_lng - o.pickup_lng) / 2), 2)
            ))
        ) AS route_km,
        EXTRACT(EPOCH FROM (d.delivered_at - o.created_at)) AS fulfillment_seconds
    FROM orders o
    LEFT JOIN deliveries d ON d.order_id = o.id
    WHERE o.status = 'DELIVERED'
)
SELECT
    CASE
        WHEN route_km < 3.0  THEN '0-3 km (Short)'
        WHEN route_km < 10.0 THEN '3-10 km (Medium)'
        ELSE '10+ km (Long)'
    END AS distance_band,
    CASE
        WHEN order_hour BETWEEN 12 AND 14 OR order_hour BETWEEN 18 AND 21 THEN 'Peak'
        ELSE 'Off-Peak'
    END AS demand_window,
    COUNT(*) AS delivered_count,
    ROUND(AVG(fulfillment_seconds)::NUMERIC, 2) AS avg_fulfillment_sec,
    ROUND(100.0 * COUNT(*) FILTER (WHERE fulfillment_seconds <= 900) / COUNT(*), 2) AS sla_15m_pct
FROM enriched_orders
GROUP BY 1, 2
ORDER BY 1, 2;
