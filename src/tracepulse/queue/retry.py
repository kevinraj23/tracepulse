"""Pure helpers for deterministic content hashing and backoff calculation."""

import hashlib
import json
import random


def compute_content_sha256(tenant_id: str, raw_logs: list[str]) -> str:
    """Hash (tenant_id, raw_logs) deterministically for multi-tenant idempotency."""
    canonical = json.dumps(
        {"tenant_id": tenant_id, "raw_logs": raw_logs},
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_backoff_seconds(
    attempts: int,
    *,
    base_seconds: float = 1.0,
    max_seconds: float = 30.0,
    rng: random.Random | None = None,
) -> float:
    """Return capped exponential backoff with bounded full-jitter in [0.5 * exp, exp]."""
    if attempts < 1:
        attempts = 1
    if base_seconds <= 0:
        return 0.0
    cap = min(max_seconds, base_seconds * (2 ** (attempts - 1)))
    generator = rng if rng is not None else random
    return cap * (0.5 + 0.5 * generator.random())
