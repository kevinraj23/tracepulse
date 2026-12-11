"""Thread-safe in-memory unit-test double implementing QueueRepository.

This module is strictly for fast unit and FastAPI contract testing on machines
without a local PostgreSQL service; multi-process SKIP LOCKED behavior is
verified separately against live PostgreSQL in tests/test_postgres_chaos.py.
"""

from datetime import datetime, timedelta, timezone
import threading
from typing import Any, Callable
import uuid

from tracepulse.queue.base import JobNotFoundError, StaleFencingTokenError
from tracepulse.queue.models import JobRecord, JobStatus, ProcessedBatchRecord
from tracepulse.queue.retry import compute_backoff_seconds, compute_content_sha256


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class InMemoryQueue:
    """In-process QueueRepository test double with deterministic clock injection."""

    def __init__(self, *, clock: Callable[[], datetime] = _utc_now) -> None:
        self._clock = clock
        self._lock = threading.RLock()
        self._jobs: dict[str, JobRecord] = {}
        self._by_hash: dict[str, str] = {}
        self._processed: dict[str, ProcessedBatchRecord] = {}

    def ensure_schema(self) -> None:
        return None

    def enqueue(
        self,
        tenant_id: str,
        raw_logs: list[str],
        *,
        max_attempts: int = 3,
    ) -> tuple[JobRecord, bool]:
        digest = compute_content_sha256(tenant_id, raw_logs)
        with self._lock:
            existing_id = self._by_hash.get(digest)
            if existing_id is not None:
                return self._jobs[existing_id], True

            now = self._clock()
            job_id = str(uuid.uuid4())
            record = JobRecord(
                id=job_id,
                tenant_id=tenant_id,
                content_sha256=digest,
                raw_logs=list(raw_logs),
                status=JobStatus.PENDING,
                fencing_token=0,
                worker_id=None,
                lease_expires_at=None,
                attempts=0,
                max_attempts=max_attempts,
                next_run_at=now,
                last_error=None,
                created_at=now,
                updated_at=now,
            )
            self._jobs[job_id] = record
            self._by_hash[digest] = job_id
            return record, False

    def get_job(self, job_id: str) -> JobRecord | None:
        with self._lock:
            return self._jobs.get(job_id)

    def get_processed_batch(self, job_id: str) -> ProcessedBatchRecord | None:
        with self._lock:
            return self._processed.get(job_id)

    def reap_expired_leases(self) -> int:
        with self._lock:
            now = self._clock()
            reaped = 0
            for job_id, job in list(self._jobs.items()):
                if (
                    job.status == JobStatus.RUNNING
                    and job.lease_expires_at is not None
                    and job.lease_expires_at < now
                ):
                    exhausted = job.attempts >= job.max_attempts
                    self._jobs[job_id] = JobRecord(
                        id=job.id,
                        tenant_id=job.tenant_id,
                        content_sha256=job.content_sha256,
                        raw_logs=job.raw_logs,
                        status=JobStatus.DEAD if exhausted else JobStatus.PENDING,
                        fencing_token=job.fencing_token,
                        worker_id=None,
                        lease_expires_at=None,
                        attempts=job.attempts,
                        max_attempts=job.max_attempts,
                        next_run_at=job.next_run_at if exhausted else now,
                        last_error=(
                            "lease expired after max_attempts"
                            if exhausted
                            else "worker lease expired; reclaimed"
                        ),
                        created_at=job.created_at,
                        updated_at=now,
                    )
                    reaped += 1
            return reaped

    def claim_batch(
        self,
        worker_id: str,
        *,
        limit: int = 1,
        lease_seconds: float = 15.0,
    ) -> list[JobRecord]:
        with self._lock:
            now = self._clock()
            ready = sorted(
                (
                    j
                    for j in self._jobs.values()
                    if j.status == JobStatus.PENDING and j.next_run_at <= now
                ),
                key=lambda j: (j.created_at, j.id),
            )[:limit]
            claimed: list[JobRecord] = []
            for job in ready:
                updated = JobRecord(
                    id=job.id,
                    tenant_id=job.tenant_id,
                    content_sha256=job.content_sha256,
                    raw_logs=job.raw_logs,
                    status=JobStatus.RUNNING,
                    fencing_token=job.fencing_token + 1,
                    worker_id=worker_id,
                    lease_expires_at=now + timedelta(seconds=lease_seconds),
                    attempts=job.attempts + 1,
                    max_attempts=job.max_attempts,
                    next_run_at=job.next_run_at,
                    last_error=job.last_error,
                    created_at=job.created_at,
                    updated_at=now,
                )
                self._jobs[job.id] = updated
                claimed.append(updated)
            return claimed

    def heartbeat(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        *,
        lease_seconds: float = 15.0,
    ) -> JobRecord:
        with self._lock:
            job = self._jobs.get(job_id)
            if (
                job is None
                or job.status != JobStatus.RUNNING
                or job.worker_id != worker_id
                or job.fencing_token != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"Stale heartbeat rejected for job={job_id} worker={worker_id} token={fencing_token}"
                )
            now = self._clock()
            updated = JobRecord(
                id=job.id,
                tenant_id=job.tenant_id,
                content_sha256=job.content_sha256,
                raw_logs=job.raw_logs,
                status=job.status,
                fencing_token=job.fencing_token,
                worker_id=job.worker_id,
                lease_expires_at=now + timedelta(seconds=lease_seconds),
                attempts=job.attempts,
                max_attempts=job.max_attempts,
                next_run_at=job.next_run_at,
                last_error=job.last_error,
                created_at=job.created_at,
                updated_at=now,
            )
            self._jobs[job_id] = updated
            return updated

    def complete(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        summary: dict[str, Any],
    ) -> JobRecord:
        with self._lock:
            job = self._jobs.get(job_id)
            if (
                job is None
                or job.status != JobStatus.RUNNING
                or job.worker_id != worker_id
                or job.fencing_token != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"Stale complete rejected for job={job_id} worker={worker_id} token={fencing_token}"
                )
            now = self._clock()
            updated = JobRecord(
                id=job.id,
                tenant_id=job.tenant_id,
                content_sha256=job.content_sha256,
                raw_logs=job.raw_logs,
                status=JobStatus.COMPLETED,
                fencing_token=job.fencing_token,
                worker_id=job.worker_id,
                lease_expires_at=None,
                attempts=job.attempts,
                max_attempts=job.max_attempts,
                next_run_at=job.next_run_at,
                last_error=job.last_error,
                created_at=job.created_at,
                updated_at=now,
            )
            self._jobs[job_id] = updated
            if job_id not in self._processed:
                self._processed[job_id] = ProcessedBatchRecord(
                    job_id=job.id,
                    content_sha256=job.content_sha256,
                    tenant_id=job.tenant_id,
                    fencing_token=job.fencing_token,
                    worker_id=worker_id,
                    line_count=len(job.raw_logs),
                    summary=dict(summary),
                    processed_at=now,
                )
            return updated

    def fail(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        error_message: str,
        *,
        base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
    ) -> JobRecord:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job {job_id} not found")
            if (
                job.status != JobStatus.RUNNING
                or job.worker_id != worker_id
                or job.fencing_token != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"Stale fail rejected for job={job_id} worker={worker_id} token={fencing_token}"
                )
            now = self._clock()
            exhausted = job.attempts >= job.max_attempts
            delay = (
                0.0
                if exhausted
                else compute_backoff_seconds(
                    job.attempts,
                    base_seconds=base_backoff_seconds,
                    max_seconds=max_backoff_seconds,
                )
            )
            updated = JobRecord(
                id=job.id,
                tenant_id=job.tenant_id,
                content_sha256=job.content_sha256,
                raw_logs=job.raw_logs,
                status=JobStatus.DEAD if exhausted else JobStatus.PENDING,
                fencing_token=job.fencing_token,
                worker_id=None,
                lease_expires_at=None,
                attempts=job.attempts,
                max_attempts=job.max_attempts,
                next_run_at=job.next_run_at if exhausted else now + timedelta(seconds=delay),
                last_error=error_message,
                created_at=job.created_at,
                updated_at=now,
            )
            self._jobs[job_id] = updated
            return updated

    def list_dlq(self, *, limit: int = 50) -> list[JobRecord]:
        with self._lock:
            dead = [j for j in self._jobs.values() if j.status == JobStatus.DEAD]
            dead.sort(key=lambda j: j.updated_at, reverse=True)
            return dead[:limit]

    def replay_dlq_job(self, job_id: str) -> JobRecord:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job.status != JobStatus.DEAD:
                raise JobNotFoundError(f"Job {job_id} is missing or not in DEAD status")
            now = self._clock()
            updated = JobRecord(
                id=job.id,
                tenant_id=job.tenant_id,
                content_sha256=job.content_sha256,
                raw_logs=job.raw_logs,
                status=JobStatus.PENDING,
                fencing_token=job.fencing_token,
                worker_id=None,
                lease_expires_at=None,
                attempts=0,
                max_attempts=job.max_attempts,
                next_run_at=now,
                last_error=None,
                created_at=job.created_at,
                updated_at=now,
            )
            self._jobs[job_id] = updated
            return updated

    def close(self) -> None:
        return None
