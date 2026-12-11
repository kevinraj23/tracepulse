"""PostgreSQL integration and real SIGKILL crash-recovery chaos tests.

These tests execute automatically on Kaggle (Cell 1 + Cell 4) and in CI where
DATABASE_URL points to a live PostgreSQL instance. They are skipped only when
DATABASE_URL is not configured in the local environment.
"""

from concurrent.futures import ThreadPoolExecutor
import os
import pathlib
import signal
import subprocess
import sys
import time
from typing import Iterator

from fastapi.testclient import TestClient
import psycopg2
import pytest

from tracepulse.api.main import create_app
from tracepulse.config import Settings
from tracepulse.queue.base import StaleFencingTokenError
from tracepulse.queue.models import JobStatus
from tracepulse.queue.postgres_queue import PostgresQueue
from tracepulse.worker import default_process_logs, process_once

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(
        not DATABASE_URL,
        reason="DATABASE_URL not set; PostgreSQL chaos tests run on Kaggle/CI",
    ),
]


@pytest.fixture()
def pg_queue() -> Iterator[PostgresQueue]:
    q = PostgresQueue(DATABASE_URL)
    q.ensure_schema()
    with psycopg2.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE processed_batches, jobs")
        conn.commit()
    try:
        yield q
    finally:
        q.close()


def test_concurrent_skip_locked_processes_each_job_once(pg_queue: PostgresQueue) -> None:
    total_jobs = 20
    job_ids: list[str] = []
    for idx in range(total_jobs):
        job, dedup = pg_queue.enqueue(
            f"tenant-{idx}",
            [f"INFO boot step {idx}", f"ERROR sample {idx}"],
        )
        assert dedup is False
        job_ids.append(job.id)

    def _run_worker(worker_idx: int) -> int:
        worker_q = PostgresQueue(DATABASE_URL)
        handled = 0
        try:
            while True:
                count = process_once(
                    worker_q,
                    f"worker-{worker_idx}",
                    handler=default_process_logs,
                    lease_seconds=10.0,
                    heartbeat_interval=0.0,
                    limit=1,
                )
                if count == 0:
                    break
                handled += count
        finally:
            worker_q.close()
        return handled

    with ThreadPoolExecutor(max_workers=4) as pool:
        counts = list(pool.map(_run_worker, range(4)))

    assert sum(counts) == total_jobs

    with psycopg2.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT job_id) FROM processed_batches")
            row_count, distinct_jobs = cur.fetchone()
    assert row_count == total_jobs
    assert distinct_jobs == total_jobs


def test_sigkill_worker_recovery_and_zombie_fencing(
    pg_queue: PostgresQueue,
    tmp_path: pathlib.Path,
) -> None:
    job, _ = pg_queue.enqueue(
        "chaos-tenant",
        ["ERROR Block blk_99 failed on 10.0.0.2", "WARN retrying block"],
        max_attempts=3,
    )

    ready_file = tmp_path / "zombie_ready.txt"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT / "src")

    proc = subprocess.Popen(
        [
            sys.executable,
            str(REPO_ROOT / "tests" / "chaos_worker_runner.py"),
            "--worker-id",
            "worker-zombie",
            "--mode",
            "hang",
            "--lease-seconds",
            "1.5",
            "--ready-file",
            str(ready_file),
        ],
        env=env,
    )

    try:
        deadline = time.monotonic() + 10.0
        while not ready_file.exists():
            assert time.monotonic() < deadline, "Zombie worker never claimed the job"
            assert proc.poll() is None, f"Zombie worker exited early with {proc.returncode}"
            time.sleep(0.05)

        claimed = pg_queue.get_job(job.id)
        assert claimed is not None
        assert claimed.status == JobStatus.RUNNING
        assert claimed.fencing_token == 1

        # Hard-kill worker mid-lease without cleanup.
        if hasattr(signal, "SIGKILL"):
            os.kill(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
        proc.wait(timeout=5.0)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Wait until the 1.5s lease expires, then recover with a healthy worker.
    time.sleep(1.8)
    recovered = process_once(
        pg_queue,
        "worker-survivor",
        handler=default_process_logs,
        lease_seconds=10.0,
        heartbeat_interval=0.0,
        limit=1,
    )
    assert recovered == 1

    final_job = pg_queue.get_job(job.id)
    assert final_job is not None
    assert final_job.status == JobStatus.COMPLETED
    assert final_job.fencing_token == 2
    assert final_job.worker_id == "worker-survivor"

    # Simulate the dead zombie attempting a late write using stale token=1.
    with pytest.raises(StaleFencingTokenError):
        pg_queue.complete(
            job.id,
            "worker-zombie",
            1,
            {"line_count": 2, "error_lines": 1, "warn_lines": 1},
        )

    processed = pg_queue.get_processed_batch(job.id)
    assert processed is not None
    assert processed.worker_id == "worker-survivor"
    assert processed.fencing_token == 2


def test_postgres_concurrent_ingest_idempotency_and_dlq_replay(
    pg_queue: PostgresQueue,
) -> None:
    settings = Settings(
        database_url=DATABASE_URL,
        lease_seconds=10.0,
        max_attempts=2,
        base_backoff_seconds=0.0,
        max_backoff_seconds=0.0,
        worker_poll_seconds=0.1,
        allow_inmemory_dev=False,
    )
    app = create_app(queue=pg_queue, settings=settings)

    payload = {"tenant_id": "pg-acme", "raw_logs": ["ERROR fatal timeout"]}
    with TestClient(app) as client:
        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(
                pool.map(
                    lambda _: client.post("/v1/ingest", json=payload),
                    range(8),
                )
            )
        assert all(r.status_code == 202 for r in responses)
        returned_ids = {r.json()["job_id"] for r in responses}
        assert len(returned_ids) == 1
        job_id = returned_ids.pop()

        def _poison(_job):
            raise RuntimeError("boom")

        assert process_once(pg_queue, "w1", handler=_poison, base_backoff_seconds=0.0, heartbeat_interval=0.0) == 0
        assert process_once(pg_queue, "w1", handler=_poison, base_backoff_seconds=0.0, heartbeat_interval=0.0) == 0

        dlq = client.get("/v1/dlq").json()
        assert dlq["count"] == 1
        assert dlq["items"][0]["job_id"] == job_id

        replay = client.post(f"/v1/dlq/{job_id}/replay")
        assert replay.status_code == 200
        assert replay.json()["status"] == "PENDING"

        assert process_once(pg_queue, "w2", heartbeat_interval=0.0) == 1
        done = client.get(f"/v1/jobs/{job_id}").json()
        assert done["status"] == "COMPLETED"
        assert done["processed_summary"]["error_lines"] == 1
