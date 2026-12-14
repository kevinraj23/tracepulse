"""Unit and live Redis Lua token-bucket rate limiter tests."""

from concurrent.futures import ThreadPoolExecutor
import os
import time
from typing import Iterator

from fastapi.testclient import TestClient
import pytest

from tracepulse.api.main import create_app
from tracepulse.config import Settings
from tracepulse.queue.memory_queue import InMemoryQueue
from tracepulse.ratelimit import InMemoryTokenBucketLimiter, RedisTokenBucketLimiter

REDIS_URL = os.getenv("REDIS_URL", "").strip()


class _FakeMonoClock:
    def __init__(self) -> None:
        self.t = 100.0

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def test_inmemory_token_bucket_burst_refill_and_429_header() -> None:
    clock = _FakeMonoClock()
    limiter = InMemoryTokenBucketLimiter(capacity=2, refill_per_sec=1.0, clock=clock)
    q = InMemoryQueue()
    settings = Settings(
        database_url=None,
        lease_seconds=10.0,
        max_attempts=3,
        base_backoff_seconds=1.0,
        max_backoff_seconds=10.0,
        worker_poll_seconds=0.1,
        allow_inmemory_dev=True,
    )
    app = create_app(queue=q, rate_limiter=limiter, settings=settings)

    with TestClient(app) as client:
        r1 = client.post("/v1/ingest", json={"tenant_id": "t1", "raw_logs": ["line 1"]})
        r2 = client.post("/v1/ingest", json={"tenant_id": "t1", "raw_logs": ["line 2"]})
        r3 = client.post("/v1/ingest", json={"tenant_id": "t1", "raw_logs": ["line 3"]})
        assert r1.status_code == 202
        assert r2.status_code == 202
        assert r3.status_code == 429
        assert int(r3.headers["Retry-After"]) >= 1

        # Independent tenant has its own bucket.
        other = client.post("/v1/ingest", json={"tenant_id": "t2", "raw_logs": ["line 1"]})
        assert other.status_code == 202

        # Advance fake clock by 1.2s -> 1 token refilled for t1.
        clock.advance(1.2)
        recovered = client.post("/v1/ingest", json={"tenant_id": "t1", "raw_logs": ["line 4"]})
        assert recovered.status_code == 202


@pytest.fixture()
def redis_limiter() -> Iterator[RedisTokenBucketLimiter]:
    limiter = RedisTokenBucketLimiter(
        REDIS_URL,
        capacity=5,
        refill_per_sec=2.0,
        key_prefix="tracepulse:test:rl",
    )
    limiter.reset("burst-tenant")
    limiter.reset("concurrent-tenant")
    try:
        yield limiter
    finally:
        limiter.reset("burst-tenant")
        limiter.reset("concurrent-tenant")
        limiter.close()


@pytest.mark.redis
@pytest.mark.skipif(not REDIS_URL, reason="REDIS_URL not set; Redis Lua tests run on Kaggle/CI")
def test_redis_lua_token_bucket_atomic_concurrency_and_refill(
    redis_limiter: RedisTokenBucketLimiter,
) -> None:
    # 12 concurrent requests against capacity=5 must allow at most 5 under atomic Lua.
    with ThreadPoolExecutor(max_workers=12) as pool:
        decisions = list(
            pool.map(lambda _: redis_limiter.allow("concurrent-tenant"), range(12))
        )

    allowed_count = sum(1 for d in decisions if d.allowed)
    denied = [d for d in decisions if not d.allowed]
    assert allowed_count == 5
    assert len(denied) == 7
    assert all(d.retry_after_seconds >= 1 for d in denied)

    # Wait 0.6s at 2 tokens/sec => >= 1 token refilled cleanly.
    time.sleep(0.6)
    after_wait = redis_limiter.allow("concurrent-tenant")
    assert after_wait.allowed is True
