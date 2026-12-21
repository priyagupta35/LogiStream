import logging
from typing import Optional
import redis.asyncio as aioredis
from api.config import settings

logger = logging.getLogger("logistream.redis")


class RedisClient:
    def __init__(self):
        self._redis: Optional[aioredis.Redis] = None

    async def connect(self):
        try:
            self._redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
            await self._redis.ping()
            logger.info("Connected to Redis successfully")
        except Exception as exc:
            logger.warning("Could not connect to Redis at %s: %s", settings.REDIS_URL, exc)
            self._redis = None

    async def disconnect(self):
        if self._redis:
            await self._redis.aclose()
            logger.info("Redis connection closed")
            self._redis = None

    @property
    def client(self) -> Optional[aioredis.Redis]:
        return self._redis

    async def update_driver_location(
        self, driver_id: str, lat: float, lng: float, status: str = "AVAILABLE"
    ):
        """Update coordinates and mirror the authoritative database availability state."""
        if not self._redis:
            return
        info_key = f"driver:{driver_id}:info"
        await self._redis.hset(info_key, mapping={"lat": str(lat), "lng": str(lng), "status": status})
        await self._redis.expire(info_key, 120)
        if status == "AVAILABLE":
            await self._redis.geoadd(settings.REDIS_DRIVER_GEO_KEY, (lng, lat, driver_id))
        else:
            await self._redis.zrem(settings.REDIS_DRIVER_GEO_KEY, driver_id)

    async def find_nearest_driver(
        self, pickup_lat: float, pickup_lng: float, radius_km: float = 25.0
    ) -> Optional[str]:
        """Return the nearest explicitly AVAILABLE driver; unknown status is not eligible."""
        if not self._redis:
            return None
        try:
            results = await self._redis.geosearch(
                name=settings.REDIS_DRIVER_GEO_KEY,
                longitude=pickup_lng,
                latitude=pickup_lat,
                radius=radius_km,
                unit="km",
                sort="ASC",
                count=20,
            )
            for driver_id in results:
                if await self._redis.hget(f"driver:{driver_id}:info", "status") == "AVAILABLE":
                    return driver_id
            return None
        except Exception as exc:
            logger.error("Error executing Redis GEOSEARCH: %s", exc)
            return None

    async def set_driver_status(self, driver_id: str, status: str):
        if not self._redis:
            return
        await self._redis.hset(f"driver:{driver_id}:info", "status", status)
        if status == "AVAILABLE":
            info = await self._redis.hgetall(f"driver:{driver_id}:info")
            if info.get("lat") is not None and info.get("lng") is not None:
                await self._redis.geoadd(
                    settings.REDIS_DRIVER_GEO_KEY,
                    (float(info["lng"]), float(info["lat"]), driver_id),
                )
        else:
            await self._redis.zrem(settings.REDIS_DRIVER_GEO_KEY, driver_id)

    async def set_driver_busy(self, driver_id: str):
        await self.set_driver_status(driver_id, "BUSY")

    async def set_driver_available(self, driver_id: str, lat: float, lng: float):
        if self._redis:
            await self._redis.hset(
                f"driver:{driver_id}:info",
                mapping={"status": "AVAILABLE", "lat": str(lat), "lng": str(lng)},
            )
            await self._redis.expire(f"driver:{driver_id}:info", 120)
            await self._redis.geoadd(settings.REDIS_DRIVER_GEO_KEY, (lng, lat, driver_id))


redis_client = RedisClient()
