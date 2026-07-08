import logging
import redis.asyncio as aioredis
from typing import Optional
from inventory_service.app.config import settings
from shared.logging_utils import setup_logger

logger = setup_logger("inventory_redis")

import os

USE_MOCK = os.environ.get("USE_MOCK", "false").lower() == "true"

class MockRedis:
    """In-memory fallback cache when Redis is unavailable."""
    def __init__(self):
        self._data = {}
        
    async def get(self, key: str) -> Optional[str]:
        return self._data.get(key)
        
    async def set(self, key: str, value: str, ex: Optional[int] = None):
        self._data[key] = str(value)
        
    async def delete(self, key: str):
        self._data.pop(key, None)
        
    async def close(self):
        pass

class RedisCache:
    """
    Asynchronous Redis client wrapper for stock cache-aside operations.
    Fails safely: if Redis goes down, operations log errors but let the service
    fall back to PostgreSQL.
    """
    def __init__(self, redis_url: str):
        self.redis_url = redis_url
        self.client: Optional[aioredis.Redis] = None

    def connect(self):
        """Initialize the connection pool (or MockRedis if running in mock mode)."""
        if USE_MOCK:
            self.client = MockRedis()
            logger.info("Mock Redis client initialized (In-Memory)")
        else:
            self.client = aioredis.from_url(self.redis_url, decode_responses=True)
            logger.info("Asynchronous Redis client initialized")

    async def close(self):
        """Close connection pool."""
        if self.client:
            await self.client.close()
            logger.info("Redis client connection closed")

    async def get_stock_level(self, product_id: str) -> Optional[int]:
        """Fetch stock count from cache. Returns None on cache miss or connection failure."""
        if not self.client:
            return None
        try:
            val = await self.client.get(f"stock:{product_id}")
            if val is not None:
                logger.info(f"Cache HIT for product '{product_id}': {val} items")
                return int(val)
            logger.info(f"Cache MISS for product '{product_id}'")
            return None
        except Exception as e:
            logger.error(f"Redis cache connection failed during GET: {e}. Falling back to Database.")
            return None

    async def set_stock_level(self, product_id: str, quantity: int):
        """Cache stock level with a 1-hour Time-to-Live (TTL)."""
        if not self.client:
            return
        try:
            await self.client.set(f"stock:{product_id}", quantity, ex=3600)
            logger.info(f"Stock level cached for product '{product_id}': {quantity} (TTL: 1h)")
        except Exception as e:
            logger.error(f"Redis cache connection failed during SET: {e}")

    async def invalidate_stock_level(self, product_id: str):
        """Invalidate the cache entry to force subsequent reads to hit the database (Write-Through/Cache-Aside invalidate)."""
        if not self.client:
            return
        try:
            await self.client.delete(f"stock:{product_id}")
            logger.info(f"Cache key deleted/invalidated for product '{product_id}'")
        except Exception as e:
            logger.error(f"Redis cache connection failed during DELETE: {e}")

redis_cache = RedisCache(settings.redis_url)
