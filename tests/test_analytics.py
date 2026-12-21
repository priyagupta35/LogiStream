import csv
import os
import tempfile
import unittest
from datetime import datetime, timedelta

from api.utils.analytics_calc import (
    compute_driver_leaderboard,
    compute_funnel_metrics,
    compute_pareto_breaches,
    compute_spatial_hotspots,
    compute_statistical_insights,
    compute_summary_metrics,
    compute_timeseries_metrics,
    confidence_interval_mean,
    detect_outliers_iqr,
    fit_eta_ols_model,
    haversine_km,
    percentile,
    proportion_confidence_interval,
    two_proportion_z_test,
    welch_t_test,
)
from seed_analytics_demo import export_records_to_csv, generate_synthetic_orders


class TestAnalyticsCalc(unittest.TestCase):
    def setUp(self):
        self.t0 = datetime(2026, 10, 23, 10, 0, 0)
        self.orders = [
            {
                "id": "ord-1",
                "status": "DELIVERED",
                "package_weight_kg": 4.0,
                "pickup_lat": 22.5726,
                "pickup_lng": 88.3639,
                "delivery_lat": 22.5950,
                "delivery_lng": 88.4000,
                "created_at": self.t0,
                "assigned_at": self.t0 + timedelta(seconds=10),
                "picked_up_at": self.t0 + timedelta(seconds=130),
                "delivered_at": self.t0 + timedelta(seconds=610),  # 10m 10s
            },
            {
                "id": "ord-2",
                "status": "DELIVERED",
                "package_weight_kg": 6.0,
                "pickup_lat": 22.5726,
                "pickup_lng": 88.3639,
                "delivery_lat": 22.7000,
                "delivery_lng": 88.4500,
                "created_at": self.t0 + timedelta(minutes=15),
                "assigned_at": self.t0 + timedelta(minutes=15, seconds=20),
                "picked_up_at": self.t0 + timedelta(minutes=18, seconds=20),
                "delivered_at": self.t0 + timedelta(minutes=35, seconds=20),  # 20m 20s -> SLA miss @ 15m
            },
            {
                "id": "ord-3",
                "status": "IN_TRANSIT",
                "package_weight_kg": 2.0,
                "pickup_lat": 22.5600,
                "pickup_lng": 88.3500,
                "delivery_lat": 22.5650,
                "delivery_lng": 88.3550,
                "created_at": self.t0 + timedelta(hours=1),
                "assigned_at": self.t0 + timedelta(hours=1, seconds=30),
                "picked_up_at": self.t0 + timedelta(hours=1, seconds=90),
                "delivered_at": None,
            },
            {
                "id": "ord-4",
                "status": "CANCELLED",
                "package_weight_kg": 1.0,
                "pickup_lat": 22.5600,
                "pickup_lng": 88.3500,
                "delivery_lat": 22.5700,
                "delivery_lng": 88.3600,
                "created_at": self.t0 + timedelta(hours=1, minutes=10),
                "assigned_at": None,
                "picked_up_at": None,
                "delivered_at": None,
            },
        ]
        self.drivers = [
            {"id": "drv-1", "full_name": "Rahul", "vehicle_type": "Electric Van", "status": "AVAILABLE"},
            {"id": "drv-2", "full_name": "Amit", "vehicle_type": "Motorcycle", "status": "BUSY"},
        ]

    def test_percentile_interpolation(self):
        self.assertIsNone(percentile([], 50))
        self.assertEqual(percentile([10.0], 95), 10.0)
        self.assertEqual(percentile([10.0, 20.0, 30.0, 40.0], 50), 25.0)
        self.assertEqual(percentile([10.0, 20.0, 30.0, 40.0], 95), 38.5)

    def test_summary_metrics_and_sla(self):
        summary = compute_summary_metrics(self.orders, self.drivers, sla_minutes=15.0)
        self.assertEqual(summary["total_orders"], 4)
        self.assertEqual(summary["delivered_orders"], 2)
        self.assertEqual(summary["in_flight_orders"], 1)
        self.assertEqual(summary["cancelled_orders"], 1)
        self.assertEqual(summary["completion_rate_pct"], 50.0)
        self.assertEqual(summary["cancellation_rate_pct"], 25.0)
        # 1 of 2 delivered orders finished within 15 min (610s <= 900s, 1220s > 900s)
        self.assertEqual(summary["sla_compliance_pct"], 50.0)
        self.assertEqual(summary["total_payload_kg"], 13.0)
        self.assertEqual(summary["avg_payload_kg"], 3.25)

        latencies = summary["stage_latency_seconds"]
        self.assertEqual(latencies["avg_dispatch_seconds"], 20.0)  # (10 + 20 + 30) / 3
        self.assertEqual(latencies["avg_fulfillment_seconds"], 915.0)  # (610 + 1220) / 2
        self.assertEqual(summary["fleet"]["utilization_pct"], 50.0)

    def test_summary_empty_inputs(self):
        summary = compute_summary_metrics([], [])
        self.assertEqual(summary["total_orders"], 0)
        self.assertIsNone(summary["sla_compliance_pct"])
        self.assertEqual(summary["fleet"]["utilization_pct"], 0.0)

    def test_funnel_metrics(self):
        funnel = compute_funnel_metrics(self.orders)
        self.assertEqual(funnel["total_orders"], 4)
        conversion = {item["stage"]: item for item in funnel["lifecycle_conversion"]}
        self.assertEqual(conversion["OrderCreated"]["count"], 4)
        self.assertEqual(conversion["DriverAssigned"]["count"], 3)
        self.assertEqual(conversion["OrderPickedUp"]["count"], 3)
        self.assertEqual(conversion["OrderDelivered"]["count"], 2)
        self.assertEqual(conversion["OrderDelivered"]["conversion_pct"], 50.0)

    def test_driver_leaderboard(self):
        deliveries = [
            {
                "driver_id": "drv-1",
                "order_status": "DELIVERED",
                "package_weight_kg": 4.0,
                "pickup_lat": 22.5726,
                "pickup_lng": 88.3639,
                "delivery_lat": 22.5950,
                "delivery_lng": 88.4000,
                "assigned_at": self.t0 + timedelta(seconds=10),
                "picked_up_at": self.t0 + timedelta(seconds=130),
                "delivered_at": self.t0 + timedelta(seconds=610),
            },
            {
                "driver_id": "drv-2",
                "order_status": "IN_TRANSIT",
                "package_weight_kg": 2.0,
                "pickup_lat": 22.5600,
                "pickup_lng": 88.3500,
                "delivery_lat": 22.5650,
                "delivery_lng": 88.3550,
                "assigned_at": self.t0 + timedelta(seconds=30),
                "picked_up_at": self.t0 + timedelta(seconds=90),
                "delivered_at": None,
            },
        ]
        board = compute_driver_leaderboard(self.drivers, deliveries)
        self.assertEqual(len(board), 2)
        self.assertEqual(board[0]["driver_id"], "drv-1")
        self.assertEqual(board[0]["completed_deliveries"], 1)
        self.assertEqual(board[0]["completion_rate_pct"], 100.0)
        self.assertAlmostEqual(
            board[0]["total_distance_km"],
            round(haversine_km(22.5726, 88.3639, 22.5950, 88.4000), 2),
        )
        self.assertEqual(board[1]["completed_deliveries"], 0)

    def test_timeseries_and_spatial_hotspots(self):
        ts = compute_timeseries_metrics(self.orders, granularity="hour")
        self.assertEqual(len(ts), 2)
        self.assertEqual(ts[0]["bucket"], "2026-10-23 10:00")
        self.assertEqual(ts[0]["orders_created"], 2)
        self.assertEqual(ts[0]["orders_delivered"], 2)
        self.assertEqual(ts[1]["bucket"], "2026-10-23 11:00")
        self.assertEqual(ts[1]["orders_cancelled"], 1)

        hotspots = compute_spatial_hotspots(self.orders, precision=2)
        self.assertGreaterEqual(len(hotspots["pickup_hotspots"]), 2)
        bands = hotspots["distance_distribution"]
        self.assertEqual(bands["short_0_to_3km"], 2)
        self.assertEqual(bands["medium_3_to_10km"], 1)
        self.assertEqual(bands["long_10km_plus"], 1)

    def test_synthetic_dataset_generator_and_csv_export(self):
        rec1 = generate_synthetic_orders(count=30, seed=7)
        rec2 = generate_synthetic_orders(count=30, seed=7)
        self.assertEqual(len(rec1), 30)
        self.assertEqual([r["order_id"] for r in rec1], [r["order_id"] for r in rec2])

        for r in rec1:
            if r["assigned_at"] and r["created_at"]:
                self.assertGreaterEqual(r["assigned_at"], r["created_at"])
            if r["picked_up_at"] and r["assigned_at"]:
                self.assertGreaterEqual(r["picked_up_at"], r["assigned_at"])
            if r["delivered_at"] and r["picked_up_at"]:
                self.assertGreaterEqual(r["delivered_at"], r["picked_up_at"])

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_file = os.path.join(tmpdir, "out.csv")
            export_records_to_csv(rec1, csv_file)
            with open(csv_file, "r", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 30)

    def test_confidence_intervals_and_hypothesis_tests(self):
        ci = confidence_interval_mean([100.0, 110.0, 120.0, 130.0])
        self.assertEqual(ci["mean"], 115.0)
        self.assertLess(ci["lower"], 115.0)
        self.assertGreater(ci["upper"], 115.0)

        pci = proportion_confidence_interval(50, 100)
        self.assertEqual(pci["rate_pct"], 50.0)
        self.assertAlmostEqual(pci["lower_pct"], 40.2, places=1)
        self.assertAlmostEqual(pci["upper_pct"], 59.8, places=1)

        z_res = two_proportion_z_test(10, 100, 50, 100)
        self.assertTrue(z_res["statistically_significant_alpha_05"])
        self.assertLess(z_res["p_value"], 0.001)

        t_res = welch_t_test([900, 950, 1000, 1050, 1100], [400, 420, 440, 460, 480])
        self.assertTrue(t_res["statistically_significant_alpha_05"])
        self.assertGreater(t_res["diff"], 500.0)

    def test_outliers_pareto_ols_and_insights(self):
        synth = generate_synthetic_orders(count=60, seed=11)
        for idx, rec in enumerate(synth):
            rec["id"] = rec["order_id"]
        # Inject one extreme outlier order
        synth[0]["status"] = "DELIVERED"
        synth[0]["delivered_at"] = synth[0]["created_at"] + timedelta(seconds=9000)

        insights = compute_statistical_insights(synth, sla_minutes=15.0)
        self.assertGreater(insights["delivered_sample_size"], 30)
        self.assertGreaterEqual(insights["outlier_analysis"]["outlier_count"], 1)
        self.assertGreater(len(insights["pareto_breaches_by_hub"]), 0)
        self.assertAlmostEqual(
            insights["pareto_breaches_by_hub"][-1]["cumulative_breach_share_pct"],
            100.0,
            places=1,
        )
        eta = insights["eta_regression_model"]
        self.assertIsNotNone(eta)
        self.assertGreater(eta["coef_per_km_seconds"], 0.0)
        self.assertGreaterEqual(eta["r_squared"], 0.0)

    def test_fit_eta_ols_recovers_linear_signal(self):
        rows = []
        for i in range(1, 25):
            km = float(i % 10 + 1)
            kg = float((i * 2) % 8 + 1)
            peak = i % 2 == 0
            dur = 120.0 + 70.0 * km + 10.0 * kg + (200.0 if peak else 0.0)
            rows.append(
                {
                    "route_km": km,
                    "package_weight_kg": kg,
                    "is_peak_hour": peak,
                    "fulfillment_seconds": dur,
                }
            )
        model = fit_eta_ols_model(rows)
        self.assertAlmostEqual(model["r_squared"], 1.0, places=3)
        self.assertAlmostEqual(model["coef_per_km_seconds"], 70.0, places=1)
        self.assertAlmostEqual(model["coef_peak_hour_penalty_seconds"], 200.0, places=1)

        out = detect_outliers_iqr([{"order_id": "a", "fulfillment_seconds": 100.0}])
        self.assertEqual(out["outlier_count"], 0)
        pareto = compute_pareto_breaches([], sla_minutes=15.0)
        self.assertEqual(pareto, [])


if __name__ == "__main__":
    unittest.main()
