from prometheus_client import Counter, Histogram, Gauge

cache_hits_total = Counter(
    "cache_hits_total",
    "Total number of cache hits",
    ["content_type"],
)

origin_requests_total = Counter(
    "origin_requests_total",
    "Total requests to origin server",
    ["content_type"],
)

http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"],
)

redis_memory_bytes = Gauge(
    "redis_memory_bytes",
    "Redis memory usage in bytes",
)

redis_keys_count = Gauge(
    "redis_keys_count",
    "Number of keys in Redis",
)

cache_hit_ratio = Gauge(
    "cache_hit_ratio",
    "Cache hit ratio percentage",
)

stampede_origin_calls = Counter(
    "stampede_origin_calls",
    "Number of origin calls due to cache stampede",
)


class MetricsRecorder:
    @staticmethod
    def record_cache_hit(content_type: str):
        cache_hits_total.labels(content_type=content_type).inc()

    @staticmethod
    def record_origin_request(content_type: str):
        origin_requests_total.labels(content_type=content_type).inc()

    @staticmethod
    def record_request_duration(method: str, endpoint: str, duration: float):
        http_request_duration_seconds.labels(method=method, endpoint=endpoint).observe(
            duration
        )

    @staticmethod
    def record_redis_memory(bytes_used: float):
        redis_memory_bytes.set(bytes_used)

    @staticmethod
    def record_redis_keys_count(count: int):
        redis_keys_count.set(count)

    @staticmethod
    def record_cache_hit_ratio(ratio: float):
        cache_hit_ratio.set(ratio)

    @staticmethod
    def record_stampede_call():
        stampede_origin_calls.inc()
