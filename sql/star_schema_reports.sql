-- ============================================================================
-- LogiStream: Star Schema Warehouse SQL Reports (CTEs & Window Functions)
-- Target Tables: fact_delivery, dim_driver, dim_date
-- ============================================================================

-- 1. Average Delivery Time Report (Daily + Rolling 7-Day Window + Overall Mean)
WITH daily_delivery_times AS (
    SELECT
        dd.date_key,
        dd.full_date,
        dd.day_name,
        dd.is_weekend,
        COUNT(*) FILTER (WHERE fd.is_delivered)                                     AS delivered_orders,
        ROUND(AVG(fd.dispatch_seconds) FILTER (WHERE fd.is_delivered)::NUMERIC, 2)  AS avg_dispatch_sec,
        ROUND(AVG(fd.pickup_seconds) FILTER (WHERE fd.is_delivered)::NUMERIC, 2)    AS avg_pickup_sec,
        ROUND(AVG(fd.transit_seconds) FILTER (WHERE fd.is_delivered)::NUMERIC, 2)   AS avg_transit_sec,
        ROUND(AVG(fd.delivery_duration_seconds) FILTER (WHERE fd.is_delivered)::NUMERIC, 2) AS avg_delivery_sec,
        ROUND(
            (100.0 * COUNT(*) FILTER (WHERE fd.is_delivered AND fd.sla_met_15m)
            / NULLIF(COUNT(*) FILTER (WHERE fd.is_delivered), 0))::NUMERIC,
            2
        )                                                                           AS sla_15m_pct
    FROM fact_delivery fd
    JOIN dim_date dd ON dd.date_key = fd.date_key
    GROUP BY dd.date_key, dd.full_date, dd.day_name, dd.is_weekend
)
SELECT
    full_date,
    day_name,
    is_weekend,
    delivered_orders,
    avg_dispatch_sec,
    avg_pickup_sec,
    avg_transit_sec,
    avg_delivery_sec,
    ROUND(
        AVG(avg_delivery_sec) OVER (
            ORDER BY full_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    ) AS rolling_7d_avg_delivery_sec,
    ROUND(
        (avg_delivery_sec - LAG(avg_delivery_sec) OVER (ORDER BY full_date))::NUMERIC,
        2
    ) AS dod_delivery_sec_change,
    ROUND(AVG(avg_delivery_sec) OVER ()::NUMERIC, 2) AS overall_avg_delivery_sec,
    sla_15m_pct
FROM daily_delivery_times
ORDER BY full_date;


-- 2. Top Drivers Report (Window Ranking + Fleet Share %)
WITH driver_stats AS (
    SELECT
        drv.driver_key,
        drv.driver_id,
        COALESCE(drv.driver_name, drv.driver_id)                                   AS driver_name,
        COALESCE(drv.vehicle_type, 'Unknown')                                      AS vehicle_type,
        COUNT(fd.delivery_key)                                                     AS total_assigned_orders,
        COUNT(*) FILTER (WHERE fd.is_delivered)                                    AS completed_deliveries,
        ROUND(COALESCE(SUM(fd.route_distance_km) FILTER (WHERE fd.is_delivered), 0)::NUMERIC, 2) AS total_distance_km,
        ROUND(AVG(fd.delivery_duration_seconds) FILTER (WHERE fd.is_delivered)::NUMERIC, 2) AS avg_delivery_sec,
        ROUND(
            (100.0 * COUNT(*) FILTER (WHERE fd.is_delivered AND fd.sla_met_15m)
            / NULLIF(COUNT(*) FILTER (WHERE fd.is_delivered), 0))::NUMERIC,
            2
        )                                                                          AS sla_15m_pct
    FROM dim_driver drv
    LEFT JOIN fact_delivery fd ON fd.driver_key = drv.driver_key
    GROUP BY drv.driver_key, drv.driver_id, drv.driver_name, drv.vehicle_type
)
SELECT
    DENSE_RANK() OVER (
        ORDER BY completed_deliveries DESC, avg_delivery_sec ASC NULLS LAST
    ) AS driver_rank,
    driver_id,
    driver_name,
    vehicle_type,
    total_assigned_orders,
    completed_deliveries,
    ROUND(
        (100.0 * completed_deliveries / NULLIF(SUM(completed_deliveries) OVER (), 0))::NUMERIC,
        2
    ) AS share_of_completed_pct,
    total_distance_km,
    avg_delivery_sec,
    sla_15m_pct
FROM driver_stats
ORDER BY driver_rank, driver_name;


-- 3. Failure & Cancellation Rate Report (Daily Trend + Cumulative Window + Risk Rank)
WITH daily_outcomes AS (
    SELECT
        dd.full_date,
        COUNT(*)                                    AS total_orders,
        COUNT(*) FILTER (WHERE fd.is_delivered)     AS delivered_orders,
        COUNT(*) FILTER (WHERE fd.is_failed)        AS failed_orders,
        COUNT(*) FILTER (WHERE fd.is_cancelled)     AS cancelled_orders,
        ROUND((100.0 * COUNT(*) FILTER (WHERE fd.is_failed) / NULLIF(COUNT(*), 0))::NUMERIC, 2) AS failure_rate_pct,
        ROUND((100.0 * COUNT(*) FILTER (WHERE fd.is_cancelled) / NULLIF(COUNT(*), 0))::NUMERIC, 2) AS cancellation_rate_pct,
        ROUND(
            (100.0 * COUNT(*) FILTER (WHERE fd.is_failed OR fd.is_cancelled) / NULLIF(COUNT(*), 0))::NUMERIC,
            2
        )                                           AS non_completion_rate_pct
    FROM fact_delivery fd
    JOIN dim_date dd ON dd.date_key = fd.date_key
    GROUP BY dd.full_date
)
SELECT
    full_date,
    total_orders,
    delivered_orders,
    failed_orders,
    cancelled_orders,
    failure_rate_pct,
    cancellation_rate_pct,
    non_completion_rate_pct,
    SUM(failed_orders) OVER (ORDER BY full_date) AS cumulative_failed_orders,
    ROUND(
        AVG(failure_rate_pct) OVER (
            ORDER BY full_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::NUMERIC,
        2
    ) AS rolling_7d_failure_rate_pct,
    DENSE_RANK() OVER (ORDER BY failure_rate_pct DESC, total_orders DESC) AS highest_failure_day_rank
FROM daily_outcomes
ORDER BY full_date;
