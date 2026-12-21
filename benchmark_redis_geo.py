import argparse
import asyncio
import statistics
import time
import httpx

from api.config import settings
from api.utils.redis_client import RedisClient

DRIVERS = [
    ("bench-drv-1", 22.5726, 88.3639),
    ("bench-drv-2", 22.5850, 88.3750),
    ("bench-drv-3", 22.5600, 88.3500),
    ("bench-drv-4", 22.5900, 88.3900),
]


def summarize(name: str, samples_ms: list[float]) -> None:
    s = sorted(samples_ms)
    n = len(s)
    pct = lambda p: s[max(0, min(n - 1, int(n * p) - 1))]
    print(
        f"{name}: n={n} min={s[0]:.3f}ms mean={statistics.mean(s):.3f}ms "
        f"p50={pct(0.50):.3f}ms p95={pct(0.95):.3f}ms p99={pct(0.99):.3f}ms max={s[-1]:.3f}ms"
    )


async def main(api_url: str | None = None) -> None:
    rc = RedisClient()
    await rc.connect()
    if not rc.client:
        raise RuntimeError(f"Could not connect to Redis at {settings.REDIS_URL}")

    for drv_id, lat, lng in DRIVERS:
        await rc.update_driver_location(drv_id, lat, lng)

    # Warmup
    for _ in range(50):
        await rc.client.geosearch(
            name=settings.REDIS_DRIVER_GEO_KEY,
            longitude=88.3639,
            latitude=22.5726,
            radius=25.0,
            unit="km",
            sort="ASC",
            count=5,
        )

    n_iters = 1000
    raw_latencies = []
    for _ in range(n_iters):
        t0 = time.perf_counter()
        await rc.client.geosearch(
            name=settings.REDIS_DRIVER_GEO_KEY,
            longitude=88.3639,
            latitude=22.5726,
            radius=25.0,
            unit="km",
            sort="ASC",
            count=5,
        )
        raw_latencies.append((time.perf_counter() - t0) * 1000.0)

    service_latencies = []
    for _ in range(n_iters):
        t0 = time.perf_counter()
        await rc.find_nearest_driver(22.5726, 88.3639, radius_km=25.0)
        service_latencies.append((time.perf_counter() - t0) * 1000.0)

    summarize("redis_geosearch_raw", raw_latencies)
    summarize("redis_find_nearest_driver", service_latencies)

    if api_url:
        http_latencies = []
        async with httpx.AsyncClient(timeout=10) as client:
            for _ in range(20):
                await client.get(
                    f"{api_url.rstrip('/')}/drivers/nearby",
                    params={"lat": 22.5726, "lng": 88.3639, "radius_km": 25.0},
                )
            for _ in range(200):
                t0 = time.perf_counter()
                resp = await client.get(
                    f"{api_url.rstrip('/')}/drivers/nearby",
                    params={"lat": 22.5726, "lng": 88.3639, "radius_km": 25.0},
                )
                resp.raise_for_status()
                http_latencies.append((time.perf_counter() - t0) * 1000.0)
        summarize("http_get_drivers_nearby", http_latencies)

    for drv_id, _, _ in DRIVERS:
        await rc.client.zrem(settings.REDIS_DRIVER_GEO_KEY, drv_id)
        await rc.client.delete(f"driver:{drv_id}:info")

    await rc.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Benchmark Redis GEO query latency.")
    parser.add_argument("--api-url", default=None, help="Optional API base URL (e.g. http://localhost:8000/api/v1)")
    args = parser.parse_args()
    asyncio.run(main(api_url=args.api_url))
