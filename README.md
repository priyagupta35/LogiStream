<div align="center">

# LogiStream 🚚
### Event-Driven Logistics & Real-Time Delivery Backend Engine

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-Confluent_7.6_KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-7.0_GEO-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![Streamlit](https://img.shields.io/badge/Streamlit-PyDeck_3D-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://streamlit.io/)

<p align="center">
  An event-driven logistics backend & data engineering pipeline simulating real-time dispatch systems.<br/>
  Engineered to showcase <b>distributed systems</b>, <b>transactional outbox & idempotency</b>, <b>spatial fleet indexing</b>, and <b>star-schema warehouse analytics</b>.
</p>

> *"I built an event-driven logistics backend that processes asynchronous delivery events, manages real-time driver state, guarantees event delivery via a transactional outbox, and loads events into an idempotent PostgreSQL star schema with data quality checks and live tracking."*

---


https://github.com/user-attachments/assets/62710820-aaaa-4f95-8bf8-4c8f8a38c8c8


</div>

## 📌 Architectural Overview

LogiStream decouples client write operations from spatial dispatch and telemetric delivery pipelines using an asynchronous event mesh:

```
                            ┌───────────────────────────────────┐
                            │    Client / Dispatch Operator     │
                            └─────────────────┬─────────────────┘
                                              │ POST /orders
                                              ▼
                            ┌───────────────────────────────────┐
                            │         FastAPI Engine            │
                            │   • Order + Outbox Persistence    │
                            │   • Background Outbox Relay       │
                            └─────────────────┬─────────────────┘
                                              │ OrderCreated
                                              ▼
                            ┌───────────────────────────────────┐
                            │       Apache Kafka Broker         │
                            │    Topic: orders.events           │
                            │    (Keyed by order_id)            │
                            └─────────┬───────────────┬─────────┘
                                      │               │
                                      ▼               └───────────────────────┐
                            ┌───────────────────────────────────┐             ▼
                            │     Dispatch Consumer Service     │   ┌───────────────────────────┐
                            │   • Idempotency Guard Table       │   │ Warehouse Kafka ETL       │
                            │   • Redis GEO Nearest Search      │   │ • fact_delivery           │
                            └─────────┬───────────────┬─────────┘   │ • dim_driver / dim_date   │
              Nearest Driver Found    │               │ No Driver   │ • Data Quality Checks     │
                                      ▼               ▼             └───────────────────────────┘
                ┌───────────────────────────┐   ┌───────────────────────────┐
                │ DriverAssigned Event      │   │ Kafka orders.retry / dlq  │
                │ Topic: delivery.events    │   └───────────────────────────┘
                └─────────────┬─────────────┘
                              │
              ┌───────────────┴───────────────┐
              ▼                               ▼
┌───────────────────────────┐   ┌───────────────────────────┐
│ Active Fleet Simulator    │   │ Live WebSocket Streaming  │
│ • GPS interpolation       │   │ • Real-time coordinate push│
│ • OrderPickedUp           │   │ • Streamlit 3D Dashboard  │
│ • InTransit / Delivered   │   └───────────────────────────┘
└───────────────────────────┘
```

---

## 🛠️ Technology Stack

| Layer | Technologies | Architectural Responsibility |
| :--- | :--- | :--- |
| **API & Gateway** | Python 3.11+, FastAPI, Pydantic v2 | High-performance asynchronous REST & WebSocket endpoints |
| **Event Backbone** | Apache Kafka (KRaft mode) | Partitioned event topics (`orders.events`, `delivery.events`, `orders.retry`, `orders.dlq`) |
| **Real-Time Spatial State**| Redis 7 (GEO commands) | Spatial fleet indexing via `GEOADD` and `GEOSEARCH` |
| **Relational Persistence**| PostgreSQL 16, SQLAlchemy 2.0 | ACID transactions, `outbox_events` relay, and `processed_events` deduplication |
| **Data Warehouse & Quality** | PostgreSQL Star Schema, SQL, Pytest | `fact_delivery`, `dim_driver`, `dim_date`, idempotent Kafka ETL, quality checks & CTE/window reports |
| **Telemetry & Visuals** | Streamlit + PyDeck 3D | Real-time operations dashboard with interactive route arcs and live driver pins |
| **Observability** | Prometheus | HTTP request count and latency metrics exposed at `/metrics` |
| **Containerization** | Docker, Docker Compose | 1-command reproducible cluster environment |
| **Cloud Deployment** | Render Cloud Blueprint (`render.yaml`)| Render blueprint included |

---

## 🛡️ Reliability & Fault Tolerance Guarantees

1. **Transactional Outbox (`outbox_events`):**
   - Order creation (`OrderCreated`), cancellation (`OrderCancelled`), and dispatch (`DriverAssigned`) write an `OutboxEvent` row in the **same atomic PostgreSQL transaction** as the business state change.
   - After commit, a fast-path publish runs immediately and a background outbox relay (`api/utils/outbox.py`) polls `PENDING` rows (using `FOR UPDATE SKIP LOCKED` on PostgreSQL) with exponential backoff so Kafka outages never lose committed events.
2. **Transactional Idempotency (`processed_events`):**
   - Every consumer queries the `processed_events` table before applying business changes.
   - Inserting the idempotency token, updating the business entity, and writing any downstream outbox event share a **single atomic database transaction**.
   - The Kafka consumer commits the message offset **only after** the database transaction commits successfully, giving at-least-once delivery with idempotent processing.
3. **Keyed Topic Partitioning:**
   - All Kafka messages are keyed by `order_id`, ensuring strict sequential delivery per order lifecycle.
4. **Dead-Letter Queue (DLQ) & Exponential Retries:**
   - Unassignable orders or transient network failures publish to `orders.retry` with exponential backoff before routing poison-pill events to `orders.dlq`.
5. **Redis Ephemeral Spatial Cache:**
   - Inactive driver heartbeats automatically expire via Redis TTL, preventing phantom dispatch to offline units.

---

## 📦 Lifecycle Order Flow

```
Create order ──> OrderCreated ──> Kafka ──> Dispatcher (Redis GEO) ──> DriverAssigned
       │
       └──> OrderPickedUp ──> InTransit ──> OutForDelivery ──> OrderDelivered
```

---

## 🔌 API Specification

### 1. Authentication (`/api/v1/auth`)
| Method | Endpoint | Description | Access |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/auth/register` | Register customer or driver account | Public |
| `POST` | `/api/v1/auth/login` | Authenticate and obtain JWT token | Public |
| `GET` | `/api/v1/auth/me` | Fetch active user profile | Authenticated |

### 2. Orders & Logistics (`/api/v1/orders`)
| Method | Endpoint | Description | Access |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/orders` | Create delivery order & emit `OrderCreated` to Kafka | Customer |
| `GET` | `/api/v1/orders` | List delivery orders with status filters | Authenticated |
| `GET` | `/api/v1/orders/{order_id}` | Retrieve order details & delivery timeline | Authenticated |
| `POST` | `/api/v1/orders/{order_id}/cancel` | Cancel order & emit `OrderCancelled` | Customer |

### 3. Fleet Telemetry (`/api/v1/drivers`)
| Method | Endpoint | Description | Access |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/drivers/location` | Ingest GPS coordinates & index in Redis GEO | Driver |
| `PUT` | `/api/v1/drivers/{id}/status` | Update driver availability (`AVAILABLE`, `BUSY`) | Driver |
| `GET` | `/api/v1/drivers/nearby` | Nearby driver discovery via Redis GEO | Public / Internal |

### 4. Real-Time Tracking (`/api/v1/tracking`)
| Method | Endpoint | Description | Access |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/tracking/{order_id}` | Current snapshot of assigned driver coordinates | Public |
| `WS` | `/api/v1/tracking/ws/{order_id}` | WebSocket stream of live driver motion | Public |

### 5. Data Analytics & SLA Intelligence (`/api/v1/analytics`)
| Method | Endpoint | Description | Access |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/analytics/summary` | SLA compliance, completion rate, P50/P95 stage latencies & fleet utilization | Public |
| `GET` | `/api/v1/analytics/funnel` | Order status distribution & lifecycle conversion funnel | Public |
| `GET` | `/api/v1/analytics/drivers` | Driver leaderboard (completed deliveries, distance km, payload kg, pickup speed) | Public |
| `GET` | `/api/v1/analytics/timeseries` | Hourly/daily order throughput, completions & fulfillment trend | Public |
| `GET` | `/api/v1/analytics/hotspots` | Spatial pickup/delivery demand grid cells & distance bands | Public |
| `GET` | `/api/v1/analytics/pipeline` | Audit event breakdown & Kafka idempotency token count | Public |
| `GET` | `/api/v1/analytics/insights` | 95% CIs, Peak vs. Off-Peak Z-test & Welch t-test, IQR outliers, Pareto breaches & OLS ETA model | Public |

---

## 🚀 Quickstart & Single-Command Launch

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running.
- Git.

### 1. Clone the Repository
```bash
git clone https://github.com/priyagupta35/LogiStream.git
cd LogiStream
```

### 2. Start the Entire Cluster
```bash
docker compose up --build
```

> **First run only:** seed the driver fleet once the containers are up, otherwise orders stay in `CREATED`:
> `docker compose exec api python init_db.py`
>
> To also populate 240 realistic historical orders for instant SLA/funnel/hotspot analytics:
> `docker compose exec api python init_db.py --demo-orders 240`

This spins up:
- **PostgreSQL 16:** `localhost:5432`
- **Redis 7:** `localhost:6379`
- **Apache Kafka (KRaft):** `localhost:9092`
- **FastAPI Core Engine:** `http://localhost:8000/docs` *(Interactive Swagger UI)*
- **Dispatch Worker Service:** Internal container
- **Driver Telemetry Simulator:** Internal container
- **Streamlit 3D Operations Dashboard:** `http://localhost:8501`
- **Prometheus Scraper:** `http://localhost:9090`

---

## 🖥️ Live Streamlit 3D Dashboard & Analytics

Access the real-time PyDeck operations map and analytics suite at **`http://localhost:8501`**:
- **Live Operations Tab:** View live fleet vehicles moving in 3D across city coordinates, dynamic pickup-to-dropoff route arcs, and trigger `OrderCreated` events.
- **Data Analytics & SLA Insights Tab:** Monitor SLA compliance, stage latency breakdowns (Dispatch → Pickup → Transit → End-to-End), lifecycle conversion funnels, hourly throughput trends, spatial demand hotspots, and driver performance leaderboards with CSV export.

---

## 📊 Data Analytics, SQL Pack & EDA Insights

- **PostgreSQL Analytical SQL Pack ([`sql/analytics_queries.sql`](sql/analytics_queries.sql)):** Production SQL queries using CTEs, window functions (`DENSE_RANK`, `LAG`, rolling `AVG OVER`), `DATE_TRUNC`, `PERCENTILE_CONT(0.50 / 0.95)`, Haversine distance calculations, and spatial supply-demand hotspot grids.
- **Statistical Inference, Outliers & Predictive ETA (`/api/v1/analytics/insights` & Streamlit Tab):**
  - **Hypothesis Testing & 95% CIs:** Two-proportion Z-test & Welch's t-test proving peak-hour SLA compliance drops by **-28.0 pp** (6.25% vs. 34.27%, `p = 2e-5`) and adds **+466s** average delay (`p < 0.0001`).
  - **OLS ETA Regression (`R² = 0.867`, `MAE = 120.7s`):** Quantifies per-km (`+86.9s/km`), per-kg (`+9.4s/kg`), and peak-window (`+480.4s`) latency drivers with an interactive What-If ETA estimator in Streamlit.
  - **Pareto (80/20) & IQR Anomaly Detection:** Identifies the top 4 pickup hubs driving **77.9%** of SLA breaches and flags extreme tail delays (`> 2425s` IQR fence) with multi-sheet `.xlsx` executive report export.
- **EDA Notebook ([`notebooks/delivery_sla_eda.ipynb`](notebooks/delivery_sla_eda.ipynb)) & Sample Dataset ([`data/sample_deliveries.csv`](data/sample_deliveries.csv)):** Reproducible analysis of 240 multi-day synthetic deliveries generated via `seed_analytics_demo.py`.

---

## 🏗️ Data Engineering Warehouse (Star Schema, Data Quality & SQL Reports)

1. **PostgreSQL Star Schema ([`warehouse/models.py`](warehouse/models.py)):**
   - `fact_delivery` (one row per `order_id` with stage timestamps, dispatch/pickup/transit/total delivery durations, Haversine `route_distance_km`, 15-minute SLA flag, and outcome indicators).
   - `dim_driver` (surrogate `driver_key`, unique `driver_id`, name, vehicle type, status).
   - `dim_date` (`YYYYMMDD` `date_key`, calendar attributes, weekend indicator).
   - `etl_ingested_events` (deduplication log keyed by `event_id`).
2. **Idempotent Kafka-to-Postgres ETL ([`warehouse/kafka_etl.py`](warehouse/kafka_etl.py)):**
   - Consumes `orders.events` and `delivery.events` in batches and upserts into `dim_date`, `dim_driver`, and `fact_delivery` (handling out-of-order events without creating duplicates on reruns).
3. **Data Quality Checks ([`warehouse/quality_checks.py`](warehouse/quality_checks.py)):**
   - Verifies **duplicates** (natural keys + duplicate lifecycle event types per order), **missing fields**, **invalid status changes** (lifecycle state-machine transitions + timestamp chronology), and **order vs. event counts** (fact vs. ingested events and OLTP `orders` vs. `fact_delivery`).
4. **Star Schema SQL Reports ([`sql/star_schema_reports.sql`](sql/star_schema_reports.sql)):**
   - Production PostgreSQL reports using CTEs and window functions (`AVG OVER`, `LAG`, `DENSE_RANK`, `SUM OVER`) for **average delivery time**, **top drivers**, and **failure/cancellation rate**.

```bash
# 1. Load Kafka events idempotently into PostgreSQL star schema
python -m warehouse.kafka_etl

# 2. Run data quality checks (duplicates, missing fields, status transitions, count reconciliation)
python -m warehouse.quality_checks

# 3. Execute star schema CTE & window-function SQL reports in PostgreSQL
docker compose exec -T postgres psql -U logistream -d logistream_db -f /dev/stdin < sql/star_schema_reports.sql
```

---

## 🧪 Running the Test Suite

```bash
# Run all 32 unit, integration, outbox, ETL, and data quality tests (matches GitHub Actions CI)
PYTHONPATH=. python -m pytest -v tests/
```

---

## ⚡ Benchmarks & Load Testing

### 1. Redis GEO Query Latency ([`benchmark_redis_geo.py`](benchmark_redis_geo.py))

**Setup:** Redis 7 (`redis:7-alpine`) running in Docker Compose on `localhost:6379`, FastAPI (`uvicorn api.main:app --host 127.0.0.1 --port 8000`) running locally, 4 seeded GEO driver entries, and 50 warmup iterations.

**Command:**
```bash
python benchmark_redis_geo.py --api-url http://localhost:8000/api/v1
```

**Measured Results:**
| Benchmark | Samples | Min | Mean | P50 | P95 | P99 | Max |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `GEOSEARCH` (`redis_geosearch_raw`) | 1000 | 0.732 ms | 1.214 ms | 1.124 ms | 1.928 ms | 2.418 ms | 3.197 ms |
| `RedisClient.find_nearest_driver` (`GEOSEARCH` + `HGET`) | 1000 | 1.319 ms | 1.899 ms | 1.699 ms | 3.027 ms | 3.488 ms | 4.809 ms |
| `GET /api/v1/drivers/nearby` (HTTP end-to-end) | 200 | 6.704 ms | 10.891 ms | 9.777 ms | 15.633 ms | 21.234 ms | 58.722 ms |

> Because localhost TCP round-trips and the secondary `HGET` status check put `find_nearest_driver` at **1.699 ms p50** (and raw `GEOSEARCH` at **1.124 ms p50**), the API documentation describes this as low-latency Redis GEO discovery rather than sub-millisecond.

### 2. Order Ingestion Load Test ([`load_test.py`](load_test.py))

**Setup:** PostgreSQL 16, Redis 7, and Apache Kafka 7.6 running via `docker compose up -d postgres redis kafka`, with FastAPI (`uvicorn api.main:app --host 127.0.0.1 --port 8000`) running locally in Python 3.11 with transactional outbox persistence and live Kafka publishing enabled. Sends 500 `POST /api/v1/orders` requests with concurrency 20.

**Command:**
```bash
python load_test.py
```

**Measured Results:**
```text
requests=500 concurrency=20 errors=0
duration=13.9s throughput=35.9 req/s
latency ms: p50=525 p95=816 p99=1275
```

---

## 📂 Repository Structure

```text
LogiStream/
├── api/                    # FastAPI routers, SQLAlchemy models, Pydantic schemas, Kafka/Redis/Outbox utils
├── services/
│   ├── dispatch/           # Kafka consumer for nearest-driver matching (Redis GEO) + retry/DLQ routing
│   └── simulator/          # Active delivery GPS & lifecycle simulator
├── warehouse/              # Star schema models, idempotent Kafka ETL, and data quality checks
├── sql/
│   ├── analytics_queries.sql
│   └── star_schema_reports.sql
├── dashboard/              # Streamlit + PyDeck 3D operations & analytics dashboard
├── notebooks/              # Delivery SLA exploratory data analysis notebook
├── tests/                  # Pytest suite (auth, dispatch, idempotency, analytics, outbox, ETL, quality)
├── .github/workflows/ci.yml
├── benchmark_redis_geo.py
├── load_test.py
└── docker-compose.yml
```

---

## 👩‍💻 Author

**Priya Gupta**  
*B.Tech in Computer Science & Business Systems (CSBS)*  
*Netaji Subhash Engineering College, Kolkata*

- **GitHub:** [@priyagupta35](https://github.com/priyagupta35)
- **LinkedIn:** [Priya Gupta](https://www.linkedin.com/in/priya-gupta35)
- **Email:** [pg8206643@gmail.com](mailto:pg8206643@gmail.com)
