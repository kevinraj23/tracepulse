"""Pydantic request and response schemas for the TracePulse API."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

from tracepulse.queue.models import JobStatus


class IngestRequest(BaseModel):
    """Payload to submit a batch of raw log lines for asynchronous analysis."""

    tenant_id: str = Field(..., min_length=1, max_length=128)
    raw_logs: list[str] = Field(..., min_length=1, max_length=50000)


class IngestResponse(BaseModel):
    """Response from POST /v1/ingest with idempotent deduplication flag."""

    job_id: str
    tenant_id: str
    content_sha256: str
    status: JobStatus
    deduplicated: bool


class JobResponse(BaseModel):
    """Detailed state of a queued, running, completed, or dead-lettered job."""

    job_id: str
    tenant_id: str
    content_sha256: str
    status: JobStatus
    fencing_token: int
    worker_id: str | None
    attempts: int
    max_attempts: int
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    processed_summary: dict[str, Any] | None = None


class DLQListResponse(BaseModel):
    """List of dead-lettered jobs awaiting operator inspection or replay."""

    items: list[JobResponse]
    count: int


class HealthResponse(BaseModel):
    """Service liveness and storage backend indicator."""

    status: str
    backend: str
