import redis.asyncio as redis
import json
import asyncio
from typing import Optional, Dict, Any, List


class L1_сache:
    def __init__(self, max_size: int = 100):
        self.data = {}
        self.access_order = []
        self.max_size = max_size
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> Optional[Dict]:
        if key in self.data:
            self.hits += 1
            self.access_order.remove(key)
            self.access_order.append(key)
            return self.data[key]
        self.misses += 1
        return None

    def set(self, key: str, value: Dict) -> None:
        if key in self.data:
            self.access_order.remove(key)
        elif len(self.data) >= self.max_size:
            lru_key = self.access_order.pop(0)
            del self.data[lru_key]
        self.data[key] = value
        self.access_order.append(key)

    def delete(self, key: str) -> None:
        if key in self.data:
            del self.data[key]

    def clear(self) -> None:
        self.data.clear()
        self.hits = 0
        self.misses = 0


class L2_сache:
    def __init__(self, redis_url: str, default_ttl: int = 300):
        self.redis_url = redis_url
        self.redis_client: Optional[redis.Redis] = None
        self.default_ttl = default_ttl

    async def connect(self) -> None:
        self.redis_client = await redis.from_url(
            self.redis_url,
            decode_responses=True
        )
        await self.redis_client.ping()

    async def disconnect(self) -> None:
        if self.redis_client:
            await self.redis_client.close()

    async def get(self, key: str) -> Optional[Dict]:
        if not self.redis_client:
            return None

        try:
            value_json = await self.redis_client.get(key)
            if value_json:
                return json.loads(value_json)
        except Exception:
            pass

        return None

    async def set(self, key: str, value: Dict, ttl: Optional[int] = None) -> None:
        if not self.redis_client:
            return

        ttl = ttl or self.default_ttl

        try:
            value_json = json.dumps(value)
            await self.redis_client.setex(key, ttl, value_json)
        except Exception:
            pass

    async def delete(self, key: str) -> None:
        if not self.redis_client:
            return

        try:
            await self.redis_client.delete(key)
        except Exception:
            pass

    async def get_info(self) -> Dict[str, Any]:
        if not self.redis_client:
            return {}

        try:
            info = await self.redis_client.info()
            return {
                "used_memory_mb": info.get("used_memory", 0) / 1024 / 1024,
                "keys_count": await self.redis_client.dbsize(),
                "evicted_keys": info.get("evicted_keys", 0),
            }
        except Exception:
            return {}


class CacheManager:
    def __init__(self, redis_url: str, default_ttl: int = 300, l1_max_size: int = 100):
        self.l1 = L1_сache(max_size=l1_max_size)
        self.l2 = L2_сache(redis_url=redis_url, default_ttl=default_ttl)

        self.total_hits = 0
        self.total_misses = 0
        self.bandwidth_saved_kb = 0.0
        self.bandwidth_total_kb = 0.0
        self.db_calls = 0  # Лічильник звернень до БД

        self.locks = {}
        self.locks_max_size = 1000
        self.locks_access_order = []

    async def connect(self):
        await self.l2.connect()

    async def disconnect(self):
        await self.l2.disconnect()

    async def get(self, key: str) -> Optional[Dict]:
        value = self.l1.get(key)
        if value:
            self.total_hits += 1
            return value

        value = await self.l2.get(key)
        if value:
            self.l1.set(key, value)
            self.total_hits += 1
            return value

        self.total_misses += 1
        return None

    async def set(self, key: str, value: Dict, ttl: Optional[int] = None, size_kb: float = 0) -> None:
        self.l1.set(key, value)
        await self.l2.set(key, value, ttl=ttl)
        self.bandwidth_saved_kb += size_kb

    async def delete(self, key: str) -> None:
        self.l1.delete(key)
        await self.l2.delete(key)

    async def get_or_fetch(
        self,
        key: str,
        fetch_func,
        size_kb: float = 0,
        ttl: Optional[int] = None,
    ) -> Dict:
        cached = await self.get(key)
        if cached:
            return cached

        data = await fetch_func()
        if data:
            await self.set(key, data, ttl=ttl, size_kb=size_kb)

        return data

    async def get_with_mutex(
        self,
        key: str,
        fetch_func,
        size_kb: float = 0,
        ttl: Optional[int] = None,
    ) -> Dict:
        cached = await self.get(key)
        if cached:
            return cached

        if key not in self.locks:
            if len(self.locks) >= self.locks_max_size:
                oldest_key = self.locks_access_order.pop(0)
                del self.locks[oldest_key]
            self.locks[key] = asyncio.Lock()
            self.locks_access_order.append(key)

        lock = self.locks[key]

        async with lock:
            cached = await self.get(key)
            if cached:
                return cached

            data = await fetch_func()
            if data:
                await self.set(key, data, ttl=ttl, size_kb=size_kb)

            return data

    async def warm_cache(
        self,
        ids: List[int],
        fetch_func,
        size_kb: float = 0
    ):
        tasks = [
            self.get_or_fetch(f"content:{cid}", lambda cid=cid: fetch_func(cid), size_kb=size_kb)
            for cid in ids
        ]
        await asyncio.gather(*tasks, return_exceptions=True)

    def hit_ratio(self) -> float:
        total = self.total_hits + self.total_misses
        return (self.total_hits / total * 100) if total > 0 else 0.0

    def bandwidth_savings_percent(self) -> float:
        return (
            (self.bandwidth_saved_kb / self.bandwidth_total_kb * 100)
            if self.bandwidth_total_kb > 0
            else 0.0
        )

    def reset_stats(self):
        self.total_hits = 0
        self.total_misses = 0
        self.bandwidth_saved_kb = 0.0
        self.bandwidth_total_kb = 0.0
        self.db_calls = 0

    async def get_redis_info(self) -> Dict:
        return await self.l2.get_info()

    @property
    def hits(self) -> int:
        return self.total_hits

    @property
    def misses(self) -> int:
        return self.total_misses
