"""PostgreSQL-backed durable queue using FOR UPDATE SKIP LOCKED and fencing tokens."""

from contextlib import contextmanager
import json
import pathlib
from typing import Any, Iterator
import uuid

import psycopg2
from psycopg2.extras import Json, RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

from tracepulse.queue.base import JobNotFoundError, StaleFencingTokenError
from tracepulse.queue.models import JobRecord, JobStatus, ProcessedBatchRecord
from tracepulse.queue.retry import compute_backoff_seconds, compute_content_sha256

_SCHEMA_PATH = pathlib.Path(__file__).with_name("schema.sql")


def _row_to_job(row: dict[str, Any]) -> JobRecord:
    """Convert a PostgreSQL RealDictRow into a typed JobRecord."""
    raw_logs = row["raw_logs"]
    if isinstance(raw_logs, str):
        raw_logs = json.loads(raw_logs)
    return JobRecord(
        id=str(row["id"]),
        tenant_id=str(row["tenant_id"]),
        content_sha256=str(row["content_sha256"]),
        raw_logs=list(raw_logs),
        status=JobStatus(row["status"]),
        fencing_token=int(row["fencing_token"]),
        worker_id=row["worker_id"],
        lease_expires_at=row["lease_expires_at"],
        attempts=int(row["attempts"]),
        max_attempts=int(row["max_attempts"]),
        next_run_at=row["next_run_at"],
        last_error=row["last_error"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_processed(row: dict[str, Any]) -> ProcessedBatchRecord:
    """Convert a PostgreSQL processed_batches row into ProcessedBatchRecord."""
    summary = row["summary"]
    if isinstance(summary, str):
        summary = json.loads(summary)
    return ProcessedBatchRecord(
        job_id=str(row["job_id"]),
        content_sha256=str(row["content_sha256"]),
        tenant_id=str(row["tenant_id"]),
        fencing_token=int(row["fencing_token"]),
        worker_id=str(row["worker_id"]),
        line_count=int(row["line_count"]),
        summary=dict(summary),
        processed_at=row["processed_at"],
    )


class PostgresQueue:
    """Crash-safe queue implemented directly on PostgreSQL SKIP LOCKED."""

    def __init__(self, database_url: str, *, minconn: int = 1, maxconn: int = 10) -> None:
        self._pool = ThreadedConnectionPool(minconn=minconn, maxconn=maxconn, dsn=database_url)

    @contextmanager
    def _connection(self) -> Iterator[psycopg2.extensions.connection]:
        conn = self._pool.getconn()
        try:
            yield conn
        except Exception:
            conn.rollback()
            raise
        finally:
            self._pool.putconn(conn)

    def ensure_schema(self) -> None:
        ddl = _SCHEMA_PATH.read_text(encoding="utf-8")
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()

    def enqueue(
        self,
        tenant_id: str,
        raw_logs: list[str],
        *,
        max_attempts: int = 3,
    ) -> tuple[JobRecord, bool]:
        content_sha256 = compute_content_sha256(tenant_id, raw_logs)
        job_id = str(uuid.uuid4())
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO jobs (id, tenant_id, content_sha256, raw_logs, max_attempts)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (content_sha256) DO NOTHING
                    RETURNING *
                    """,
                    (job_id, tenant_id, content_sha256, Json(raw_logs), max_attempts),
                )
                row = cur.fetchone()
                if row is not None:
                    conn.commit()
                    return _row_to_job(row), False

                cur.execute("SELECT * FROM jobs WHERE content_sha256 = %s", (content_sha256,))
                existing = cur.fetchone()
                conn.commit()
                if existing is None:
                    raise RuntimeError("Idempotent lookup failed after content_sha256 conflict")
                return _row_to_job(existing), True

    def get_job(self, job_id: str) -> JobRecord | None:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
                row = cur.fetchone()
                conn.commit()
                return _row_to_job(row) if row is not None else None

    def get_processed_batch(self, job_id: str) -> ProcessedBatchRecord | None:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM processed_batches WHERE job_id = %s", (job_id,))
                row = cur.fetchone()
                conn.commit()
                return _row_to_processed(row) if row is not None else None

    def reap_expired_leases(self) -> int:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE jobs
                    SET status = CASE
                            WHEN attempts >= max_attempts THEN 'DEAD'
                            ELSE 'PENDING'
                        END,
                        worker_id = NULL,
                        lease_expires_at = NULL,
                        next_run_at = CASE
                            WHEN attempts >= max_attempts THEN next_run_at
                            ELSE NOW()
                        END,
                        last_error = CASE
                            WHEN attempts >= max_attempts THEN 'lease expired after max_attempts'
                            ELSE 'worker lease expired; reclaimed'
                        END,
                        updated_at = NOW()
                    WHERE status = 'RUNNING'
                      AND lease_expires_at < NOW()
                    """
                )
                count = cur.rowcount
            conn.commit()
            return int(count)

    def claim_batch(
        self,
        worker_id: str,
        *,
        limit: int = 1,
        lease_seconds: float = 15.0,
    ) -> list[JobRecord]:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    WITH picked AS (
                        SELECT id
                        FROM jobs
                        WHERE status = 'PENDING'
                          AND next_run_at <= NOW()
                        ORDER BY created_at ASC, id ASC
                        FOR UPDATE SKIP LOCKED
                        LIMIT %s
                    )
                    UPDATE jobs j
                    SET status = 'RUNNING',
                        worker_id = %s,
                        fencing_token = j.fencing_token + 1,
                        attempts = j.attempts + 1,
                        lease_expires_at = NOW() + (%s * INTERVAL '1 second'),
                        updated_at = NOW()
                    FROM picked
                    WHERE j.id = picked.id
                    RETURNING j.*
                    """,
                    (limit, worker_id, lease_seconds),
                )
                rows = cur.fetchall()
            conn.commit()
            return [_row_to_job(r) for r in rows]

    def heartbeat(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        *,
        lease_seconds: float = 15.0,
    ) -> JobRecord:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE jobs
                    SET lease_expires_at = NOW() + (%s * INTERVAL '1 second'),
                        updated_at = NOW()
                    WHERE id = %s
                      AND status = 'RUNNING'
                      AND worker_id = %s
                      AND fencing_token = %s
                    RETURNING *
                    """,
                    (lease_seconds, job_id, worker_id, fencing_token),
                )
                row = cur.fetchone()
                if row is None:
                    conn.rollback()
                    raise StaleFencingTokenError(
                        f"Stale heartbeat rejected for job={job_id} worker={worker_id} token={fencing_token}"
                    )
            conn.commit()
            return _row_to_job(row)

    def complete(
        self,
        job_id: str,
        worker_id: str,
        fencing_token: int,
        summary: dict[str, Any],
    ) -> JobRecord:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE jobs
                    SET status = 'COMPLETED',
                        lease_expires_at = NULL,
                        updated_at = NOW()
                    WHERE id = %s
                      AND status = 'RUNNING'
                      AND worker_id = %s
                      AND fencing_token = %s
                    RETURNING *
                    """,
                    (job_id, worker_id, fencing_token),
                )
                row = cur.fetchone()
                if row is None:
                    conn.rollback()
                    raise StaleFencingTokenError(
                        f"Stale complete rejected for job={job_id} worker={worker_id} token={fencing_token}"
                    )

                raw_logs = row["raw_logs"]
                if isinstance(raw_logs, str):
                    raw_logs = json.loads(raw_logs)

                cur.execute(
                    """
                    INSERT INTO processed_batches (
                        job_id, content_sha256, tenant_id, fencing_token, worker_id, line_count, summary
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (job_id) DO NOTHING
                    """,
                    (
                        str(row["id"]),
                        row["content_sha256"],
                        row["tenant_id"],
                        int(row["fencing_token"]),
                        worker_id,
                        len(raw_logs),
                        Json(summary),
                    ),
                )
            conn.commit()
            return _row_to_job(row)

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
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT id, status, worker_id, fencing_token, attempts, max_attempts
                    FROM jobs
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (job_id,),
                )
                current = cur.fetchone()
                if current is None:
                    conn.rollback()
                    raise JobNotFoundError(f"Job {job_id} not found")
                if (
                    current["status"] != JobStatus.RUNNING.value
                    or current["worker_id"] != worker_id
                    or int(current["fencing_token"]) != fencing_token
                ):
                    conn.rollback()
                    raise StaleFencingTokenError(
                        f"Stale fail rejected for job={job_id} worker={worker_id} token={fencing_token}"
                    )

                attempts = int(current["attempts"])
                max_attempts = int(current["max_attempts"])
                if attempts >= max_attempts:
                    cur.execute(
                        """
                        UPDATE jobs
                        SET status = 'DEAD',
                            worker_id = NULL,
                            lease_expires_at = NULL,
                            last_error = %s,
                            updated_at = NOW()
                        WHERE id = %s
                        RETURNING *
                        """,
                        (error_message, job_id),
                    )
                else:
                    backoff = compute_backoff_seconds(
                        attempts,
                        base_seconds=base_backoff_seconds,
                        max_seconds=max_backoff_seconds,
                    )
                    cur.execute(
                        """
                        UPDATE jobs
                        SET status = 'PENDING',
                            worker_id = NULL,
                            lease_expires_at = NULL,
                            next_run_at = NOW() + (%s * INTERVAL '1 second'),
                            last_error = %s,
                            updated_at = NOW()
                        WHERE id = %s
                        RETURNING *
                        """,
                        (backoff, error_message, job_id),
                    )
                updated = cur.fetchone()
            conn.commit()
            return _row_to_job(updated)

    def list_dlq(self, *, limit: int = 50) -> list[JobRecord]:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM jobs
                    WHERE status = 'DEAD'
                    ORDER BY updated_at DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = cur.fetchall()
            conn.commit()
            return [_row_to_job(r) for r in rows]

    def replay_dlq_job(self, job_id: str) -> JobRecord:
        with self._connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE jobs
                    SET status = 'PENDING',
                        attempts = 0,
                        next_run_at = NOW(),
                        worker_id = NULL,
                        lease_expires_at = NULL,
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE id = %s
                      AND status = 'DEAD'
                    RETURNING *
                    """,
                    (job_id,),
                )
                row = cur.fetchone()
                if row is None:
                    conn.rollback()
                    raise JobNotFoundError(f"Job {job_id} is missing or not in DEAD status")
            conn.commit()
            return _row_to_job(row)

    def close(self) -> None:
        self._pool.closeall()
