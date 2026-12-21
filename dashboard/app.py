import io
import os
import time
import pandas as pd
import pydeck as pdk
import requests
import streamlit as st

st.set_page_config(
    page_title="LogiStream | Real-Time Logistics & Analytics",
    page_icon="🚚",
    layout="wide",
)


def _resolve_api_base_url() -> str:
    raw = os.getenv("API_BASE_URL", "http://api:8000/api/v1").strip().rstrip("/")
    if not raw.startswith("http://") and not raw.startswith("https://"):
        raw = f"https://{raw}"
    if not raw.endswith("/api/v1"):
        raw = f"{raw}/api/v1"
    return raw


API_BASE_URL = _resolve_api_base_url()
API_ROOT_URL = API_BASE_URL.removesuffix("/api/v1")

st.markdown(
    """
<style>
    .metric-card {
        background-color: #1E293B;
        border-radius: 8px;
        padding: 16px;
        color: white;
    }
</style>
""",
    unsafe_allow_html=True,
)

st.title("🚚 LogiStream: Real-Time Logistics & Analytics Engine")
st.caption("Event-Driven Logistics & SLA Intelligence powered by Apache Kafka, Redis GEO, PostgreSQL, and FastAPI")

# Sidebar: Health & Controls
st.sidebar.header("🕹️ Operations & Analytics Controls")
try:
    r = requests.get(f"{API_ROOT_URL}/health", timeout=2)
    if r.status_code == 200:
        st.sidebar.success("✅ Backend API: ONLINE")
    else:
        st.sidebar.warning("⚠️ Backend API: Degrading")
except Exception:
    st.sidebar.error("❌ Backend API: Offline")

auto_refresh = st.sidebar.toggle("🔄 Auto-refresh Live Ops (2s)", value=True)
sla_target_minutes = st.sidebar.slider("⏱️ SLA Target (minutes)", min_value=5, max_value=120, value=15, step=5)
window_choice = st.sidebar.selectbox("📅 Analytics Window", ["All Time", "Last 24 Hours", "Last 1 Hour"])
window_hours = {"All Time": None, "Last 24 Hours": 24, "Last 1 Hour": 1}[window_choice]

# Sidebar: Create Order Simulation
st.sidebar.subheader("📦 Inject Test Delivery Event")
pickup_addr = st.sidebar.text_input("Pickup Address", "Central Hub, Downtown")
pickup_lat = st.sidebar.number_input("Pickup Lat", value=22.5726, format="%.4f")
pickup_lng = st.sidebar.number_input("Pickup Lng", value=88.3639, format="%.4f")

delivery_addr = st.sidebar.text_input("Delivery Address", "Northside Business Park")
delivery_lat = st.sidebar.number_input("Delivery Lat", value=22.5950, format="%.4f")
delivery_lng = st.sidebar.number_input("Delivery Lng", value=88.4000, format="%.4f")
package_weight = st.sidebar.number_input("Package Weight (kg)", min_value=0.1, max_value=500.0, value=2.5, step=0.5)

if st.sidebar.button("🚀 Emit 'OrderCreated' Event", use_container_width=True):
    try:
        reg_payload = {
            "email": "demo_customer@logistream.com",
            "password": "Password123",
            "full_name": "Demo Customer",
            "role": "CUSTOMER",
        }
        requests.post(f"{API_BASE_URL}/auth/register", json=reg_payload, timeout=3)
        login_res = requests.post(
            f"{API_BASE_URL}/auth/login",
            json={"email": reg_payload["email"], "password": reg_payload["password"]},
            timeout=3,
        )
        token = login_res.json().get("access_token")

        order_payload = {
            "pickup_address": pickup_addr,
            "pickup_lat": pickup_lat,
            "pickup_lng": pickup_lng,
            "delivery_address": delivery_addr,
            "delivery_lat": delivery_lat,
            "delivery_lng": delivery_lng,
            "package_weight_kg": package_weight,
        }
        create_res = requests.post(
            f"{API_BASE_URL}/orders",
            json=order_payload,
            headers={"Authorization": f"Bearer {token}"},
            timeout=3,
        )
        if create_res.status_code == 201:
            st.sidebar.success(f"Order Created! ID: {create_res.json()['id'][:8]}...")
        else:
            st.sidebar.error(f"Failed to create order: {create_res.text}")
    except Exception as e:
        st.sidebar.error(f"Error: {e}")


def get_auth_headers():
    """Log in once as the demo customer and reuse the token."""
    if not st.session_state.get("token"):
        creds = {"email": "demo_customer@logistream.com", "password": "Password123"}
        try:
            requests.post(
                f"{API_BASE_URL}/auth/register",
                json={**creds, "full_name": "Demo Customer", "role": "CUSTOMER"},
                timeout=3,
            )
            login = requests.post(f"{API_BASE_URL}/auth/login", json=creds, timeout=3)
            st.session_state["token"] = login.json().get("access_token")
        except Exception:
            return {}
    return {"Authorization": f"Bearer {st.session_state['token']}"} if st.session_state.get("token") else {}


def fetch_json(path: str, params=None, headers=None, default=None):
    try:
        res = requests.get(f"{API_BASE_URL}{path}", params=params, headers=headers, timeout=3)
        if res.status_code == 200:
            return res.json()
    except Exception:
        pass
    return default


drivers_data = fetch_json("/drivers", default=[])
orders_data = fetch_json("/orders", headers=get_auth_headers(), default=[])

analytics_params = {"sla_minutes": sla_target_minutes}
if window_hours is not None:
    analytics_params["hours"] = window_hours

summary_data = fetch_json("/analytics/summary", params=analytics_params)
funnel_data = fetch_json("/analytics/funnel", params={"hours": window_hours} if window_hours else None)
driver_perf_data = fetch_json("/analytics/drivers", params={"hours": window_hours} if window_hours else None, default=[])
timeseries_data = fetch_json(
    "/analytics/timeseries",
    params={"granularity": "hour", **({"hours": window_hours} if window_hours else {})},
    default=[],
)
hotspots_data = fetch_json(
    "/analytics/hotspots",
    params={"precision": 2, **({"hours": window_hours} if window_hours else {})},
)
pipeline_data = fetch_json("/analytics/pipeline")
insights_data = fetch_json("/analytics/insights", params=analytics_params)


def build_excel_report(summary, drivers_perf, insights, ts_data) -> bytes:
    """Build a multi-sheet stakeholder Excel workbook from live analytics."""
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="xlsxwriter") as writer:
        summary_rows = [
            {"Metric": "Total Orders", "Value": summary["total_orders"]},
            {"Metric": "Delivered Orders", "Value": summary["delivered_orders"]},
            {"Metric": "Completion Rate (%)", "Value": summary["completion_rate_pct"]},
            {"Metric": f"SLA Compliance (<= {summary['sla_target_minutes']}m %)", "Value": summary["sla_compliance_pct"]},
            {"Metric": "Avg Fulfillment (sec)", "Value": summary["stage_latency_seconds"]["avg_fulfillment_seconds"]},
            {"Metric": "P50 Fulfillment (sec)", "Value": summary["stage_latency_seconds"]["p50_fulfillment_seconds"]},
            {"Metric": "P95 Fulfillment (sec)", "Value": summary["stage_latency_seconds"]["p95_fulfillment_seconds"]},
            {"Metric": "Avg Route Distance (km)", "Value": summary["avg_route_distance_km"]},
            {"Metric": "Total Payload (kg)", "Value": summary["total_payload_kg"]},
        ]
        pd.DataFrame(summary_rows).to_excel(writer, sheet_name="Executive_Summary", index=False)
        if drivers_perf:
            pd.DataFrame(drivers_perf).to_excel(writer, sheet_name="Driver_Leaderboard", index=False)
        if insights and insights.get("pareto_breaches_by_hub"):
            pd.DataFrame(insights["pareto_breaches_by_hub"]).to_excel(writer, sheet_name="Pareto_Hub_Breaches", index=False)
        if insights and insights.get("outlier_analysis", {}).get("outliers"):
            pd.DataFrame(insights["outlier_analysis"]["outliers"]).to_excel(writer, sheet_name="Outlier_Orders", index=False)
        if ts_data:
            pd.DataFrame(ts_data).to_excel(writer, sheet_name="Hourly_Timeseries", index=False)
    return buf.getvalue()

live_tab, analytics_tab = st.tabs(["🗺️ Live Operations", "📊 Data Analytics & SLA Insights"])

# ==============================================================================
# TAB 1: LIVE OPERATIONS
# ==============================================================================
with live_tab:
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Fleet Units", len(drivers_data), "Redis GEO active")
    active_deliveries = sum(
        1 for o in orders_data if o.get("status") in ["ASSIGNED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY"]
    )
    col2.metric("In-Flight Deliveries", active_deliveries, "Active state")
    completed = sum(1 for o in orders_data if o.get("status") == "DELIVERED")
    col3.metric("Completed Deliveries", completed, "Delivered")
    util_pct = summary_data["fleet"]["utilization_pct"] if summary_data else 0.0
    col4.metric("Fleet Utilization", f"{util_pct:.1f}%", "Busy / Total")

    st.subheader("🗺️ Real-Time Fleet & Active Logistics Route Map")
    map_center_lat = 22.5726
    map_center_lng = 88.3639

    driver_rows = []
    for d in drivers_data:
        if d.get("current_lat") and d.get("current_lng"):
            is_avail = d.get("status") == "AVAILABLE"
            driver_rows.append(
                {
                    "name": f"Driver {d['id'][:4]}",
                    "lat": d["current_lat"],
                    "lng": d["current_lng"],
                    "status": d.get("status"),
                    "color": [34, 197, 94, 200] if is_avail else [239, 68, 68, 200],
                }
            )

    if not driver_rows:
        driver_rows = [
            {"name": "Fleet-1", "lat": 22.5780, "lng": 88.3680, "status": "AVAILABLE", "color": [34, 197, 94, 200]},
            {"name": "Fleet-2", "lat": 22.5650, "lng": 88.3550, "status": "BUSY", "color": [239, 68, 68, 200]},
        ]

    driver_df = pd.DataFrame(driver_rows)

    arc_rows = []
    for o in orders_data:
        if o.get("status") in ["ASSIGNED", "IN_TRANSIT", "OUT_FOR_DELIVERY"]:
            arc_rows.append(
                {
                    "from_lat": o["pickup_lat"],
                    "from_lng": o["pickup_lng"],
                    "to_lat": o["delivery_lat"],
                    "to_lng": o["delivery_lng"],
                }
            )

    arc_layer = (
        pdk.Layer(
            "ArcLayer",
            data=pd.DataFrame(arc_rows),
            get_source_position=["from_lng", "from_lat"],
            get_target_position=["to_lng", "to_lat"],
            get_source_color=[59, 130, 246, 200],
            get_target_color=[249, 115, 22, 200],
            get_width=3,
        )
        if arc_rows
        else None
    )

    scatter_layer = pdk.Layer(
        "ScatterplotLayer",
        data=driver_df,
        get_position=["lng", "lat"],
        get_color="color",
        get_radius=250,
        pickable=True,
    )

    layers = [scatter_layer]
    if arc_layer:
        layers.append(arc_layer)

    view_state = pdk.ViewState(latitude=map_center_lat, longitude=map_center_lng, zoom=12, pitch=45)
    st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view_state, tooltip={"text": "{name}\nStatus: {status}"}))

    st.subheader("📋 Live Delivery Order Stream")
    if orders_data:
        df_orders = pd.DataFrame(orders_data)[["id", "status", "pickup_address", "delivery_address", "created_at"]]
        st.dataframe(df_orders, use_container_width=True)
    else:
        st.info("No active orders in the database yet. Click **'Emit OrderCreated Event'** in the sidebar to simulate one!")

# ==============================================================================
# TAB 2: DATA ANALYTICS & SLA INSIGHTS
# ==============================================================================
with analytics_tab:
    if not summary_data:
        st.warning("Analytics API is unreachable. Start the FastAPI service to inspect live logistics analytics.")
    else:
        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Total Orders", summary_data["total_orders"], f"{summary_data['completion_rate_pct']}% completed")
        sla_val = (
            f"{summary_data['sla_compliance_pct']}%"
            if summary_data["sla_compliance_pct"] is not None
            else "N/A"
        )
        k2.metric(f"SLA Compliance (≤{int(sla_target_minutes)}m)", sla_val)
        p50 = summary_data["stage_latency_seconds"]["p50_fulfillment_seconds"]
        p95 = summary_data["stage_latency_seconds"]["p95_fulfillment_seconds"]
        k3.metric("Median Fulfillment (P50)", f"{p50:.1f}s" if p50 is not None else "N/A", f"P95: {p95:.1f}s" if p95 else None)
        k4.metric("Avg Route Distance", f"{summary_data['avg_route_distance_km']} km", f"Total: {summary_data['total_route_distance_km']} km")
        k5.metric("Total Payload Moved", f"{summary_data['total_payload_kg']} kg", f"Avg: {summary_data['avg_payload_kg']} kg")

        st.divider()
        left_col, right_col = st.columns(2)

        with left_col:
            st.subheader("⏱️ Stage Latency Breakdown (seconds)")
            latencies = summary_data["stage_latency_seconds"]
            latency_rows = [
                {"Stage": "1. Dispatch", "Seconds": latencies["avg_dispatch_seconds"] or 0.0},
                {"Stage": "2. Pickup", "Seconds": latencies["avg_pickup_seconds"] or 0.0},
                {"Stage": "3. Transit", "Seconds": latencies["avg_transit_seconds"] or 0.0},
                {"Stage": "4. End-to-End", "Seconds": latencies["avg_fulfillment_seconds"] or 0.0},
            ]
            st.bar_chart(pd.DataFrame(latency_rows).set_index("Stage"))

        with right_col:
            st.subheader("🔀 Order Lifecycle Conversion Funnel")
            if funnel_data and funnel_data.get("lifecycle_conversion"):
                funnel_df = pd.DataFrame(funnel_data["lifecycle_conversion"]).set_index("stage")
                st.bar_chart(funnel_df[["count"]])
                with st.expander("View Status Breakdown"):
                    st.dataframe(pd.DataFrame(funnel_data["status_breakdown"]), use_container_width=True)

        st.subheader("📈 Hourly Order Throughput & Completions")
        if timeseries_data:
            ts_df = pd.DataFrame(timeseries_data).set_index("bucket")
            st.line_chart(ts_df[["orders_created", "orders_delivered", "orders_cancelled"]])
        else:
            st.info("No time-series order data yet for the selected window.")

        st.subheader("🏆 Driver Fleet Performance Leaderboard")
        if driver_perf_data:
            df_drivers_perf = pd.DataFrame(driver_perf_data)
            st.dataframe(df_drivers_perf, use_container_width=True)
            st.download_button(
                label="⬇️ Export Driver Performance CSV",
                data=df_drivers_perf.to_csv(index=False).encode("utf-8"),
                file_name="logistream_driver_analytics.csv",
                mime="text/csv",
            )
        else:
            st.info("No drivers registered yet. Run `init_db.py` to seed the fleet.")

        geo_col, pipe_col = st.columns([3, 2])
        with geo_col:
            st.subheader("🔥 Spatial Demand Hotspots (Pickup vs Delivery)")
            if hotspots_data and (hotspots_data["pickup_hotspots"] or hotspots_data["delivery_hotspots"]):
                hotspot_points = []
                for pt in hotspots_data["pickup_hotspots"]:
                    hotspot_points.append({**pt, "kind": "Pickup", "color": [59, 130, 246, 180], "radius": 200 + pt["order_count"] * 120})
                for pt in hotspots_data["delivery_hotspots"]:
                    hotspot_points.append({**pt, "kind": "Delivery", "color": [249, 115, 22, 180], "radius": 200 + pt["order_count"] * 120})
                hs_df = pd.DataFrame(hotspot_points)
                hs_layer = pdk.Layer(
                    "ScatterplotLayer",
                    data=hs_df,
                    get_position=["lng", "lat"],
                    get_color="color",
                    get_radius="radius",
                    pickable=True,
                )
                st.pydeck_chart(
                    pdk.Deck(
                        layers=[hs_layer],
                        initial_view_state=pdk.ViewState(latitude=22.5726, longitude=88.3639, zoom=11.5),
                        tooltip={"text": "{kind} Zone\nOrders: {order_count}"},
                    )
                )
            else:
                st.info("Spatial hotspots will appear once orders are created.")

        with pipe_col:
            st.subheader("📏 Route Distance Bands & Pipeline Health")
            if hotspots_data:
                dist_bands = hotspots_data["distance_distribution"]
                st.bar_chart(
                    pd.DataFrame(
                        [
                            {"Band": "0-3 km", "Orders": dist_bands["short_0_to_3km"]},
                            {"Band": "3-10 km", "Orders": dist_bands["medium_3_to_10km"]},
                            {"Band": "10+ km", "Orders": dist_bands["long_10km_plus"]},
                        ]
                    ).set_index("Band")
                )
            if pipeline_data:
                st.metric("Idempotency Tokens Recorded", pipeline_data["total_processed_idempotency_tokens"])
                if pipeline_data["event_breakdown"]:
                    st.dataframe(pd.DataFrame(pipeline_data["event_breakdown"]), use_container_width=True)

        # Statistical Inference, Pareto Root-Cause, Outliers & ETA Regression
        if insights_data and insights_data.get("delivered_sample_size", 0) > 0:
            st.divider()
            st.subheader("🔬 Statistical Inference, Hypothesis Testing & Predictive ETA")

            ci_col1, ci_col2, test_col1, test_col2 = st.columns(4)
            sla_ci = insights_data.get("sla_compliance_confidence_interval_95")
            if sla_ci:
                ci_col1.metric(
                    "SLA 95% CI",
                    f"{sla_ci['rate_pct']}%",
                    f"[{sla_ci['lower_pct']}%, {sla_ci['upper_pct']}%]",
                )
            lat_ci = insights_data.get("fulfillment_confidence_interval_95")
            if lat_ci:
                ci_col2.metric(
                    "Mean Fulfillment 95% CI",
                    f"{lat_ci['mean']}s",
                    f"[{lat_ci['lower']}s, {lat_ci['upper']}s]",
                )

            z_test = insights_data.get("peak_vs_offpeak_sla_z_test")
            if z_test:
                sig_label = "Significant (p < 0.05)" if z_test["statistically_significant_alpha_05"] else "Not significant"
                test_col1.metric(
                    "Peak vs Off-Peak SLA Z-Test",
                    f"p = {z_test['p_value']}",
                    f"{z_test['diff_pct_points']} pp | {sig_label}",
                )

            t_test = insights_data.get("peak_vs_offpeak_latency_t_test")
            if t_test:
                sig_label = "Significant (p < 0.05)" if t_test["statistically_significant_alpha_05"] else "Not significant"
                test_col2.metric(
                    "Peak vs Off-Peak Delay t-Test",
                    f"p = {t_test['p_value']}",
                    f"+{t_test['diff']}s | {sig_label}",
                )

            pareto_col, eta_col = st.columns(2)
            with pareto_col:
                st.markdown("**📊 Pareto (80/20) SLA Breach Attribution by Pickup Hub**")
                pareto_rows = insights_data.get("pareto_breaches_by_hub", [])
                if pareto_rows:
                    pareto_df = pd.DataFrame(pareto_rows)
                    st.bar_chart(pareto_df.set_index("pickup_hub")[["sla_breaches"]])
                    st.dataframe(pareto_df, use_container_width=True)

            with eta_col:
                st.markdown("**🧮 OLS Regression ETA Predictor**")
                eta_model = insights_data.get("eta_regression_model")
                if eta_model:
                    m1, m2, m3 = st.columns(3)
                    m1.metric("Model R²", f"{eta_model['r_squared']:.3f}")
                    m2.metric("MAE", f"{eta_model['mae_seconds']:.1f}s")
                    m3.metric("Peak Penalty", f"+{eta_model['coef_peak_hour_penalty_seconds']:.0f}s")
                    st.caption(
                        f"Formula: `ETA(s) = {eta_model['intercept_seconds']} + "
                        f"{eta_model['coef_per_km_seconds']}·km + "
                        f"{eta_model['coef_per_kg_seconds']}·kg + "
                        f"{eta_model['coef_peak_hour_penalty_seconds']}·peak`"
                    )
                    sim_km = st.slider("What-if Route Distance (km)", 1.0, 25.0, 8.0, 0.5)
                    sim_kg = st.slider("What-if Package Weight (kg)", 0.5, 25.0, 5.0, 0.5)
                    sim_peak = st.checkbox("Peak Hour Window (12–14h / 18–21h)", value=True)
                    pred_sec = max(
                        60.0,
                        eta_model["intercept_seconds"]
                        + eta_model["coef_per_km_seconds"] * sim_km
                        + eta_model["coef_per_kg_seconds"] * sim_kg
                        + (eta_model["coef_peak_hour_penalty_seconds"] if sim_peak else 0.0),
                    )
                    st.info(f"Estimated Fulfillment Time: **{pred_sec / 60:.1f} min** ({pred_sec:.0f}s)")

            outlier_info = insights_data.get("outlier_analysis", {})
            st.markdown(
                f"**🚨 IQR Anomaly Detection:** {outlier_info.get('outlier_count', 0)} outlier orders "
                f"({outlier_info.get('outlier_rate_pct', 0.0)}% above fence `{outlier_info.get('upper_fence_seconds')}s`)"
            )
            if outlier_info.get("outliers"):
                st.dataframe(pd.DataFrame(outlier_info["outliers"]), use_container_width=True)

            st.download_button(
                label="📥 Download Multi-Sheet Executive Analytics Report (.xlsx)",
                data=build_excel_report(summary_data, driver_perf_data, insights_data, timeseries_data),
                file_name="logistream_executive_analytics.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )

if auto_refresh:
    time.sleep(2)
    st.rerun()
