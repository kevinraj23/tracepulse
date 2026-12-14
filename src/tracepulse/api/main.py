"""FastAPI entrypoint for TracePulse ingestion, job status, and DLQ replay."""

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import Depends, FastAPI, HTTPException, Request, status

from tracepulse.api.schemas import (
    DLQListResponse,
    HealthResponse,
    IngestRequest,
    IngestResponse,
    JobResponse,
)
from tracepulse.config import Settings
from tracepulse.queue.base import JobNotFoundError, QueueRepository
from tracepulse.queue.memory_queue import InMemoryQueue
from tracepulse.queue.models import JobRecord
from tracepulse.queue.postgres_queue import PostgresQueue
from tracepulse.ratelimit import (
    InMemoryTokenBucketLimiter,
    RateLimiter,
    RedisTokenBucketLimiter,
)


def _to_job_response(
    job: JobRecord,
    *,
    summary: dict | None = None,
) -> JobResponse:
    return JobResponse(
        job_id=job.id,
        tenant_id=job.tenant_id,
        content_sha256=job.content_sha256,
        status=job.status,
        fencing_token=job.fencing_token,
        worker_id=job.worker_id,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        last_error=job.last_error,
        created_at=job.created_at,
        updated_at=job.updated_at,
        processed_summary=summary,
    )


def _resolve_queue(settings: Settings) -> tuple[QueueRepository, str]:
    if settings.database_url:
        return PostgresQueue(settings.database_url), "postgres"
    if settings.allow_inmemory_dev:
        return InMemoryQueue(), "inmemory"
    raise RuntimeError(
        "DATABASE_URL is not set. Provide a PostgreSQL DSN or set "
        "TRACEPULSE_ALLOW_INMEMORY=1 for local non-persistent dev."
    )


def _resolve_rate_limiter(settings: Settings) -> tuple[RateLimiter, str]:
    if settings.redis_url:
        return (
            RedisTokenBucketLimiter(
                settings.redis_url,
                capacity=settings.rate_limit_capacity,
                refill_per_sec=settings.rate_limit_refill_per_sec,
            ),
            "redis",
        )
    return (
        InMemoryTokenBucketLimiter(
            capacity=settings.rate_limit_capacity,
            refill_per_sec=settings.rate_limit_refill_per_sec,
        ),
        "inmemory",
    )


def create_app(
    *,
    queue: QueueRepository | None = None,
    rate_limiter: RateLimiter | None = None,
    settings: Settings | None = None,
) -> FastAPI:
    """Create a configured FastAPI application instance."""
    resolved_settings = settings or Settings.from_env()
    owns_queue = queue is None
    owns_limiter = rate_limiter is None

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        if queue is not None:
            active_queue = queue
            backend_name = (
                "postgres" if isinstance(queue, PostgresQueue) else "inmemory"
            )
        else:
            active_queue, backend_name = _resolve_queue(resolved_settings)

        if rate_limiter is not None:
            active_limiter = rate_limiter
        else:
            active_limiter, _ = _resolve_rate_limiter(resolved_settings)

        active_queue.ensure_schema()
        application.state.queue = active_queue
        application.state.rate_limiter = active_limiter
        application.state.backend = backend_name
        application.state.settings = resolved_settings
        try:
            yield
        finally:
            if owns_queue:
                active_queue.close()
            if owns_limiter:
                active_limiter.close()

    app = FastAPI(title="TracePulse", version="0.1.0", lifespan=lifespan)

    def get_queue(request: Request) -> QueueRepository:
        return request.app.state.queue

    def get_rate_limiter(request: Request) -> RateLimiter:
        return request.app.state.rate_limiter

    def get_settings(request: Request) -> Settings:
        return request.app.state.settings

    @app.get("/healthz", response_model=HealthResponse)
    def healthz(request: Request) -> HealthResponse:
        return HealthResponse(status="ok", backend=request.app.state.backend)

    @app.post(
        "/v1/ingest",
        response_model=IngestResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def ingest_logs(
        payload: IngestRequest,
        q: QueueRepository = Depends(get_queue),
        limiter: RateLimiter = Depends(get_rate_limiter),
        cfg: Settings = Depends(get_settings),
    ) -> IngestResponse:
        decision = limiter.allow(payload.tenant_id, cost=1)
        if not decision.allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Tenant rate limit exceeded",
                headers={"Retry-After": str(decision.retry_after_seconds)},
            )
        job, deduplicated = q.enqueue(
            payload.tenant_id,
            payload.raw_logs,
            max_attempts=cfg.max_attempts,
        )
        return IngestResponse(
            job_id=job.id,
            tenant_id=job.tenant_id,
            content_sha256=job.content_sha256,
            status=job.status,
            deduplicated=deduplicated,
        )

    @app.get("/v1/jobs/{job_id}", response_model=JobResponse)
    def get_job_status(
        job_id: str,
        q: QueueRepository = Depends(get_queue),
    ) -> JobResponse:
        job = q.get_job(job_id)
        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job {job_id} not found",
            )
        processed = q.get_processed_batch(job_id)
        return _to_job_response(
            job,
            summary=processed.summary if processed is not None else None,
        )

    @app.get("/v1/dlq", response_model=DLQListResponse)
    def list_dlq(
        limit: int = 50,
        q: QueueRepository = Depends(get_queue),
    ) -> DLQListResponse:
        dead_jobs = q.list_dlq(limit=limit)
        items = [_to_job_response(job) for job in dead_jobs]
        return DLQListResponse(items=items, count=len(items))

    @app.post("/v1/dlq/{job_id}/replay", response_model=JobResponse)
    def replay_dlq_job(
        job_id: str,
        q: QueueRepository = Depends(get_queue),
    ) -> JobResponse:
        try:
            job = q.replay_dlq_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
        return _to_job_response(job)

    return app


app = create_app()
