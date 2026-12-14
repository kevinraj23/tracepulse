"""Tenant-scoped token-bucket rate limiting (Redis Lua + in-memory unit fallback)."""

from dataclasses import dataclass
import math
import threading
import time
from typing import Callable, Protocol

import redis

_TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local t = redis.call('TIME')
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)

local state = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(state[1])
local last_refill = tonumber(state[2])

if tokens == nil or last_refill == nil then
    tokens = capacity
    last_refill = now
else
    local elapsed = math.max(0.0, now - last_refill)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
    last_refill = now
end

local ttl_ms = math.max(1000, math.ceil((capacity / math.max(refill_rate, 0.001)) * 1000 * 2))

if tokens >= requested then
    tokens = tokens - requested
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill', tostring(last_refill))
    redis.call('PEXPIRE', key, ttl_ms)
    return {1, tostring(tokens), "0"}
end

redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill', tostring(last_refill))
redis.call('PEXPIRE', key, ttl_ms)

local deficit = requested - tokens
local retry_after = 1
if refill_rate > 0 then
    retry_after = math.max(1, math.ceil(deficit / refill_rate))
end
return {0, tostring(tokens), tostring(retry_after)}
"""


@dataclass(frozen=True)
class RateLimitDecision:
    """Result of checking a tenant token bucket."""

    allowed: bool
    remaining_tokens: float
    retry_after_seconds: int


class RateLimiter(Protocol):
    """Contract shared by RedisTokenBucketLimiter and InMemoryTokenBucketLimiter."""

    def allow(self, tenant_id: str, *, cost: int = 1) -> RateLimitDecision:
        """Attempt to consume cost tokens for tenant_id."""

    def close(self) -> None:
        """Release underlying connections cleanly."""


class RedisTokenBucketLimiter:
    """Atomic Redis Lua token-bucket rate limiter keyed per tenant."""

    def __init__(
        self,
        redis_url: str,
        *,
        capacity: int = 20,
        refill_per_sec: float = 5.0,
        key_prefix: str = "tracepulse:ratelimit",
    ) -> None:
        self._client = redis.Redis.from_url(redis_url, decode_responses=True)
        self._script = self._client.register_script(_TOKEN_BUCKET_LUA)
        self._capacity = max(1, int(capacity))
        self._refill_per_sec = max(0.0, float(refill_per_sec))
        self._key_prefix = key_prefix

    def allow(self, tenant_id: str, *, cost: int = 1) -> RateLimitDecision:
        key = f"{self._key_prefix}:{tenant_id}"
        res = self._script(
            keys=[key],
            args=[self._capacity, self._refill_per_sec, max(1, int(cost))],
        )
        allowed = int(res[0]) == 1
        remaining = float(res[1])
        retry_after = int(res[2])
        return RateLimitDecision(
            allowed=allowed,
            remaining_tokens=remaining,
            retry_after_seconds=retry_after,
        )

    def reset(self, tenant_id: str) -> None:
        """Delete the bucket state for tenant_id (primarily for integration tests)."""
        self._client.delete(f"{self._key_prefix}:{tenant_id}")

    def close(self) -> None:
        self._client.close()


class InMemoryTokenBucketLimiter:
    """Thread-safe in-memory token bucket for local dev/unit tests without Redis."""

    def __init__(
        self,
        *,
        capacity: int = 20,
        refill_per_sec: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._capacity = max(1, int(capacity))
        self._refill_per_sec = max(0.0, float(refill_per_sec))
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[float, float]] = {}

    def allow(self, tenant_id: str, *, cost: int = 1) -> RateLimitDecision:
        requested = max(1, int(cost))
        with self._lock:
            now = self._clock()
            state = self._buckets.get(tenant_id)
            if state is None:
                tokens = float(self._capacity)
            else:
                prev_tokens, last_refill = state
                elapsed = max(0.0, now - last_refill)
                tokens = min(
                    float(self._capacity),
                    prev_tokens + elapsed * self._refill_per_sec,
                )

            if tokens >= requested:
                tokens -= requested
                self._buckets[tenant_id] = (tokens, now)
                return RateLimitDecision(
                    allowed=True,
                    remaining_tokens=tokens,
                    retry_after_seconds=0,
                )

            self._buckets[tenant_id] = (tokens, now)
            deficit = requested - tokens
            retry_after = (
                max(1, math.ceil(deficit / self._refill_per_sec))
                if self._refill_per_sec > 0
                else 1
            )
            return RateLimitDecision(
                allowed=False,
                remaining_tokens=tokens,
                retry_after_seconds=retry_after,
            )

    def close(self) -> None:
        return None
