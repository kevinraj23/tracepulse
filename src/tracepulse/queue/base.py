"""Abstract queue contract and domain exceptions."""

from typing import Any, Protocol

from tracepulse.queue.models import JobRecord, ProcessedBatchRecord


class StaleFencingTokenError(RuntimeError):
    """Raised when a worker attempts an update using an expired fencing token."""


class JobNotFoundError(KeyError):
    """Raised when a requested job does not exist or cannot transition from its state."""


class QueueRepository(Protocol):
    """Interface shared by PostgresQueue and the unit-test InMemoryQueue."""

    def ensure_schema(self) -> None:
        """Create required schema artifacts if they do not exist."""

    def enqueue(
        self,
        tenant_id: str,
        raw_logs: list[str],
        *,
        max_attempts: int = 3,
    ) -> tuple[JobRecord, bool]:
        """Insert a job idempotently by content hash. Returns (job, deduplicated)."""

    def get_job(self, job_id: str) -> JobRecord | None:
        """Return a job by ID, or None if missing."""

    def get_processed_batch(self, job_id: str) -> ProcessedBatchRecord | None:
        """Return the completed batch output for job_id, or None."""

    def reap_expired_leases(self) -> int:
        """Requeue or dead-letter RUNNING jobs whose lease has expired."""

    def claim_batch(
        self,
        worker_id: str,
        *,
        limit: int = 1,
        lease_seconds: float = 15.0,
    ) -> list[JobRecord]:
        """Atomically claim up to limit eligible PENDING jobs and bump fencing_token."""

    def heartbeat(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        *,
        lease_seconds: float = 15.0,
    ) -> JobRecord:
        """Extend the lease for a job only if fencing_token still matches."""

    def complete(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        summary: dict[str, Any],
    ) -> JobRecord:
        """Mark job COMPLETED and persist summary atomically if fencing_token matches."""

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
        """Requeue with backoff or move to DEAD (DLQ) if max_attempts exhausted."""

    def list_dlq(self, *, limit: int = 50) -> list[JobRecord]:
        """Return jobs currently in DEAD status."""

    def replay_dlq_job(self, job_id: str) -> JobRecord:
        """Reset a DEAD job back to PENDING for reprocessing."""

    def close(self) -> None:
        """Release underlying connections cleanly."""
