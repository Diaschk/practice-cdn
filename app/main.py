from fastapi import FastAPI, HTTPException, Path
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
from prometheus_fastapi_instrumentator import Instrumentator
from dotenv import load_dotenv
import os
import time

load_dotenv()

from .models import Content, ContentCreate, ContentUpdate, CacheMetrics, HealthCheck, ContentType
from .database import Database
from .cache import CacheManager
from .metrics import MetricsRecorder

class AppConfig:
    def __init__(self):
        self.database_type = os.getenv("DATABASE_TYPE", "postgresql")
        self.database_url = os.getenv("DATABASE_URL")
        self.redis_url = os.getenv("REDIS_URL")
        self.default_ttl = int(os.getenv("DEFAULT_TTL", "300"))
        self.l1_max_size = int(os.getenv("L1_MAX_SIZE", "100"))

        if not self.database_url:
            raise ValueError("DATABASE_URL не встановлена в .env")
        if not self.redis_url:
            raise ValueError("REDIS_URL не встановлена в .env")


class AppServices:
    def __init__(self, config: AppConfig):
        self.config = config
        self.db = Database(config.database_type, config.database_url)
        self.cache = CacheManager(config.redis_url, config.default_ttl, config.l1_max_size)

    async def startup(self) -> None:
        await self.db.connect()
        await self.cache.connect()

        count = await self.db.count()
        if count == 0:
            await self.db.seed_data(50000)

        popular_ids = await self.db.get_popular_ids(100)
        await self.cache.warm_cache(popular_ids, lambda cid: self.db.get_content(cid), size_kb=100)

    async def shutdown(self) -> None:
        await self.cache.disconnect()
        await self.db.disconnect()


config = AppConfig()
services = AppServices(config)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await services.startup()
    yield
    await services.shutdown()


app = FastAPI(title="CDN Edge Server Simulator", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


@app.get("/health", response_model=HealthCheck)
async def health():
    db_status = "ok" if services.db.pool else "disconnected"
    redis_status = "ok" if services.cache.l2.redis_client else "disconnected"

    return HealthCheck(status="healthy", database=db_status, redis=redis_status)


@app.get("/content/{content_id}", response_model=Content)
async def get_content(content_id: int = Path(gt=0)):
    start = time.time()
    cache_hit = False

    async def fetch():
        services.cache.db_calls += 1  # Лічильник звернень до БД
        MetricsRecorder.record_origin_request("unknown")
        return await services.db.get_content(content_id)

    cached = await services.cache.get(f"content:{content_id}")
    if cached:
        content = cached
        cache_hit = True
        services.cache.total_hits += 1
    else:
        content = await fetch()
        if content:
            await services.cache.set(f"content:{content_id}", content, size_kb=100)
        else:
            services.cache.total_misses += 1

    if not content:
        raise HTTPException(status_code=404, detail="Content not found")

    services.cache.bandwidth_total_kb += content.get("size_kb", 0)
    if cache_hit:
        MetricsRecorder.record_cache_hit(content.get("content_type", "unknown"))

    MetricsRecorder.record_request_duration("GET", "/content/{id}", time.time() - start)

    content["updated_at"] = content["updated_at"].isoformat() if hasattr(content["updated_at"], "isoformat") else str(content["updated_at"])
    cache_header = "HIT" if cache_hit else "MISS"
    return JSONResponse(content=content, headers={"X-Cache": cache_header})


@app.get("/content/{content_id}/protected", response_model=Content)
async def get_content_protected(content_id: int = Path(gt=0)):
    start = time.time()

    async def fetch():
        services.cache.db_calls += 1
        MetricsRecorder.record_origin_request("unknown")
        MetricsRecorder.record_stampede_call()
        return await services.db.get_content(content_id)

    content = await services.cache.get_with_mutex(f"content:{content_id}", fetch, size_kb=100)

    if not content:
        raise HTTPException(status_code=404, detail="Content not found")

    services.cache.bandwidth_total_kb += content.get("size_kb", 0)
    MetricsRecorder.record_request_duration("GET", "/content/{id}/protected", time.time() - start)

    content["updated_at"] = content["updated_at"].isoformat() if hasattr(content["updated_at"], "isoformat") else str(content["updated_at"])
    return JSONResponse(content=content, headers={"X-Cache": "PROTECTED"})


@app.post("/content", response_model=Content)
async def create_content(content: ContentCreate):
    start = time.time()

    created = await services.db.create_content(
        filename=content.filename,
        content_type=content.content_type,
        size_kb=content.size_kb,
        origin_url=content.origin_url,
    )

    MetricsRecorder.record_origin_request(content.content_type)
    MetricsRecorder.record_request_duration("POST", "/content", time.time() - start)

    return created


@app.put("/content/{content_id}", response_model=Content)
async def update_content(content_id: int, content: ContentUpdate):
    start = time.time()

    await services.cache.delete(f"content:{content_id}")

    updated = await services.db.update_content(
        content_id,
        size_kb=content.size_kb,
        origin_url=content.origin_url,
    )

    if not updated:
        raise HTTPException(status_code=404, detail="Content not found")

    MetricsRecorder.record_request_duration("PUT", "/content/{id}", time.time() - start)

    return updated


@app.delete("/content/{content_id}")
async def delete_content(content_id: int):
    start = time.time()

    await services.cache.delete(f"content:{content_id}")

    success = await services.db.delete_content(content_id)
    if not success:
        raise HTTPException(status_code=404, detail="Content not found")

    MetricsRecorder.record_request_duration("DELETE", "/content/{id}", time.time() - start)

    return {"status": "deleted"}


@app.get("/content/type/{content_type}")
async def get_content_by_type(content_type: ContentType):
    start = time.time()

    async def fetch():
        return await services.db.get_by_type(content_type)

    contents = await services.cache.get_or_fetch(f"content_type:{content_type}", fetch, size_kb=500, ttl=60)

    MetricsRecorder.record_request_duration("GET", "/content/type/{type}", time.time() - start)

    return {"type": content_type, "contents": contents, "count": len(contents)}


@app.get("/metrics/cache", response_model=CacheMetrics)
async def get_cache_metrics():
    redis_info = await services.cache.get_redis_info()
    MetricsRecorder.record_cache_hit_ratio(services.cache.hit_ratio())

    if redis_info:
        MetricsRecorder.record_redis_memory(redis_info.get("used_memory_mb", 0) * 1024 * 1024)
        MetricsRecorder.record_redis_keys_count(redis_info.get("keys_count", 0))

    return CacheMetrics(
        hit_ratio=services.cache.hit_ratio(),
        hits=services.cache.hits,
        misses=services.cache.misses,
        db_calls=services.cache.db_calls,
        bandwidth_saved_kb=services.cache.bandwidth_saved_kb,
        bandwidth_savings_percent=services.cache.bandwidth_savings_percent(),
        redis_info=redis_info,
    )


@app.post("/metrics/reset")
async def reset_metrics():
    services.cache.reset_stats()
    return {"status": "metrics reset"}


@app.delete("/cache/{key}")
async def clear_cache(key: str):
    await services.cache.delete(key)
    return {"status": "cache cleared"}


@app.post("/cache/flush")
async def flush_cache():
    services.cache.l1.clear()
    services.cache.total_hits = 0
    services.cache.total_misses = 0
    await services.cache.l2.redis_client.flushdb()
    return {"status": "cache flushed"}
