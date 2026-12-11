"""Unit and FastAPI contract tests runnable locally without PostgreSQL."""

from datetime import datetime, timedelta, timezone
import random

from fastapi.testclient import TestClient
import pytest

from tracepulse.api.main import create_app
from tracepulse.config import Settings
from tracepulse.queue.base import JobNotFoundError, StaleFencingTokenError
from tracepulse.queue.memory_queue import InMemoryQueue
from tracepulse.queue.models import JobStatus
from tracepulse.queue.retry import compute_backoff_seconds, compute_content_sha256
from tracepulse.worker import process_once


class _FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def test_content_hash_is_deterministic_and_tenant_scoped() -> None:
    logs = ["2026-12-12 ERROR timeout", "2026-12-12 INFO recovered"]
    h1 = compute_content_sha256("tenant-a", logs)
    h2 = compute_content_sha256("tenant-a", list(logs))
    h3 = compute_content_sha256("tenant-b", logs)
    assert h1 == h2
    assert h1 != h3


def test_backoff_bounds_and_cap() -> None:
    rng = random.Random(42)
    for attempt in range(1, 8):
        delay = compute_backoff_seconds(
            attempt,
            base_seconds=1.0,
            max_seconds=10.0,
            rng=rng,
        )
        expected_cap = min(10.0, 1.0 * (2 ** (attempt - 1)))
        assert 0.5 * expected_cap <= delay <= expected_cap


def test_lease_expiry_and_zombie_fencing_rejection() -> None:
    clock = _FakeClock()
    q = InMemoryQueue(clock=clock)
    job, deduplicated = q.enqueue("tenant-a", ["ERROR disk full"], max_attempts=3)
    assert deduplicated is False

    claimed_1 = q.claim_batch("worker-zombie", limit=1, lease_seconds=5.0)
    assert len(claimed_1) == 1
    assert claimed_1[0].fencing_token == 1

    # Simulate worker-zombie hanging past lease_seconds.
    clock.advance(6.0)
    assert q.reap_expired_leases() == 1

    claimed_2 = q.claim_batch("worker-survivor", limit=1, lease_seconds=5.0)
    assert len(claimed_2) == 1
    assert claimed_2[0].fencing_token == 2

    # Survivor completes cleanly.
    done = q.complete(
        job.id,
        "worker-survivor",
        claimed_2[0].fencing_token,
        {"line_count": 1, "error_lines": 1, "warn_lines": 0},
    )
    assert done.status == JobStatus.COMPLETED

    # Zombie wakes up late with stale token=1: heartbeat, complete, and fail must reject.
    with pytest.raises(StaleFencingTokenError):
        q.heartbeat(job.id, "worker-zombie", 1)
    with pytest.raises(StaleFencingTokenError):
        q.complete(job.id, "worker-zombie", 1, {"line_count": 1})
    with pytest.raises(StaleFencingTokenError):
        q.fail(job.id, "worker-zombie", 1, "late failure")

    processed = q.get_processed_batch(job.id)
    assert processed is not None
    assert processed.worker_id == "worker-survivor"
    assert processed.fencing_token == 2


def test_api_ingest_idempotency_dlq_and_replay() -> None:
    clock = _FakeClock()
    q = InMemoryQueue(clock=clock)
    settings = Settings(
        database_url=None,
        lease_seconds=10.0,
        max_attempts=2,
        base_backoff_seconds=1.0,
        max_backoff_seconds=5.0,
        worker_poll_seconds=0.1,
        allow_inmemory_dev=True,
    )
    app = create_app(queue=q, settings=settings)

    with TestClient(app) as client:
        health = client.get("/healthz")
        assert health.status_code == 200
        assert health.json()["backend"] == "inmemory"

        payload = {
            "tenant_id": "acme",
            "raw_logs": ["ERROR blk_1 failed", "WARN retry 1"],
        }
        first = client.post("/v1/ingest", json=payload)
        assert first.status_code == 202
        first_body = first.json()
        assert first_body["deduplicated"] is False
        job_id = first_body["job_id"]

        second = client.post("/v1/ingest", json=payload)
        assert second.status_code == 202
        second_body = second.json()
        assert second_body["deduplicated"] is True
        assert second_body["job_id"] == job_id

        # Force two worker failures to exhaust max_attempts=2 -> DEAD (DLQ).
        def _always_fail(_job):
            raise ValueError("simulated parser crash")

        assert process_once(q, "w1", handler=_always_fail, heartbeat_interval=0.0) == 0
        clock.advance(10.0)
        assert process_once(q, "w1", handler=_always_fail, heartbeat_interval=0.0) == 0

        job_after_fail = client.get(f"/v1/jobs/{job_id}").json()
        assert job_after_fail["status"] == "DEAD"
        assert job_after_fail["attempts"] == 2

        dlq_resp = client.get("/v1/dlq")
        assert dlq_resp.status_code == 200
        assert dlq_resp.json()["count"] == 1
        assert dlq_resp.json()["items"][0]["job_id"] == job_id

        # Replay from DLQ -> worker succeeds cleanly.
        replay_resp = client.post(f"/v1/dlq/{job_id}/replay")
        assert replay_resp.status_code == 200
        assert replay_resp.json()["status"] == "PENDING"
        assert replay_resp.json()["attempts"] == 0

        assert process_once(q, "w2", heartbeat_interval=0.0) == 1
        completed = client.get(f"/v1/jobs/{job_id}").json()
        assert completed["status"] == "COMPLETED"
        assert completed["processed_summary"] == {
            "line_count": 2,
            "error_lines": 1,
            "warn_lines": 1,
        }

        # Replaying an already completed or unknown job returns 404.
        assert client.post(f"/v1/dlq/{job_id}/replay").status_code == 404
        assert client.get("/v1/jobs/does-not-exist").status_code == 404


def test_app_fails_fast_without_database_or_dev_flag() -> None:
    settings = Settings(
        database_url=None,
        lease_seconds=10.0,
        max_attempts=3,
        base_backoff_seconds=1.0,
        max_backoff_seconds=10.0,
        worker_poll_seconds=0.1,
        allow_inmemory_dev=False,
    )
    app = create_app(settings=settings)
    with pytest.raises(RuntimeError, match="DATABASE_URL"):
        with TestClient(app):
            pass


def test_replay_missing_job_raises() -> None:
    q = InMemoryQueue()
    with pytest.raises(JobNotFoundError):
        q.replay_dlq_job("missing-id")
