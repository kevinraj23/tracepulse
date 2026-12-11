"""Domain models for queue jobs and processed outputs."""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any


class JobStatus(str, Enum):
    """Lifecycle states for a queued log batch."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    DEAD = "DEAD"


@dataclass(frozen=True)
class JobRecord:
    """Snapshot of a job row stored in the queue."""

    id: str
    tenant_id: str
    content_sha256: str
    raw_logs: list[str]
    status: JobStatus
    fencing_token: int
    worker_id: str | None
    lease_expires_at: datetime | None
    attempts: int
    max_attempts: int
    next_run_at: datetime
    last_error: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ProcessedBatchRecord:
    """Idempotent processed summary produced for a completed job."""

    job_id: str
    content_sha256: str
    tenant_id: str
    fencing_token: int
    worker_id: str
    line_count: int
    summary: dict[str, Any]
    processed_at: datetime
