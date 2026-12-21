import asyncio
import logging
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

from api.config import settings
from api.database import engine, Base, AsyncSessionLocal
from api.utils.kafka_producer import producer
from api.utils.outbox import run_outbox_relay
from api.utils.redis_client import redis_client
from api.routers import auth, orders, drivers, tracking, analytics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("logistream.api")

REQUESTS_TOTAL = Counter(
    "logistream_http_requests_total",
    "Total HTTP Requests",
    ["method", "endpoint", "status"]
)
REQUEST_DURATION = Histogram(
    "logistream_http_request_duration_seconds",
    "HTTP Request Latency in seconds",
    ["endpoint"]
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Initializing LogiStream API Service...")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("Database schemas initialized.")
    await producer.start()
    await redis_client.connect()

    outbox_stop_event = asyncio.Event()
    outbox_relay_task = asyncio.create_task(
        run_outbox_relay(AsyncSessionLocal, producer, stop_event=outbox_stop_event)
    )
    yield

    logger.info("Shutting down LogiStream API Service...")
    outbox_stop_event.set()
    await outbox_relay_task
    await producer.stop()
    await redis_client.disconnect()
    await engine.dispose()
    logger.info("Service connections cleanly closed.")


app = FastAPI(
    title=settings.PROJECT_NAME,
    description="Event-Driven Logistics & Real-Time Delivery Backend Engine.",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def monitor_requests(request: Request, call_next):
    started_at = time.perf_counter()
    response: Response = await call_next(request)
    duration = time.perf_counter() - started_at

    # Use FastAPI's normalized route template, never raw IDs/query strings.
    route = request.scope.get("route")
    endpoint = getattr(route, "path", "unmatched")
    REQUEST_DURATION.labels(endpoint=endpoint).observe(duration)
    REQUESTS_TOTAL.labels(
        method=request.method,
        endpoint=endpoint,
        status=response.status_code,
    ).inc()
    return response


@app.get("/metrics", tags=["Observability"])
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health", tags=["Health"])
async def health_check():
    return {"status": "HEALTHY", "service": "LogiStream API", "version": "1.0.0"}


app.include_router(auth.router, prefix=settings.API_V1_STR)
app.include_router(orders.router, prefix=settings.API_V1_STR)
app.include_router(drivers.router, prefix=settings.API_V1_STR)
app.include_router(tracking.router, prefix=settings.API_V1_STR)
app.include_router(analytics.router, prefix=settings.API_V1_STR)
