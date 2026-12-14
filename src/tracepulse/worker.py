"""Leased worker loop with heartbeat renewal and fencing-token safety."""

from collections import Counter, defaultdict
import logging
import os
import signal
import socket
import threading
import time
from typing import Any, Callable

from tracepulse.anomaly.session_detector import extract_session_id
from tracepulse.config import Settings
from tracepulse.parsing.drain_parser import DrainLogParser
from tracepulse.queue.base import QueueRepository, StaleFencingTokenError
from tracepulse.queue.models import JobRecord
from tracepulse.queue.postgres_queue import PostgresQueue

logger = logging.getLogger("tracepulse.worker")

BatchHandler = Callable[[JobRecord], dict[str, Any]]


def default_process_logs(job: JobRecord) -> dict[str, Any]:
    """Summarize raw log batch deterministically (Week 1 baseline handler)."""
    error_lines = sum(1 for line in job.raw_logs if "ERROR" in line or "FATAL" in line)
    warn_lines = sum(1 for line in job.raw_logs if "WARN" in line)
    return {
        "line_count": len(job.raw_logs),
        "error_lines": error_lines,
        "warn_lines": warn_lines,
    }


def drain_process_logs(
    job: JobRecord,
    *,
    parser: DrainLogParser | None = None,
) -> dict[str, Any]:
    """Parse log lines via Drain into deterministic template hashes grouped by session."""
    active_parser = parser or DrainLogParser()
    template_counts: Counter[str] = Counter()
    templates_by_id: dict[str, str] = {}
    sessions: dict[str, list[str]] = defaultdict(list)

    for line in job.raw_logs:
        parsed = active_parser.parse_line(line)
        template_counts[parsed.template_id] += 1
        templates_by_id[parsed.template_id] = parsed.template
        session_id = extract_session_id(line, fallback=f"job-{job.id}")
        sessions[session_id].append(parsed.template_id)

    baseline = default_process_logs(job)
    return {
        **baseline,
        "unique_templates": len(templates_by_id),
        "session_count": len(sessions),
        "template_counts": dict(template_counts),
        "templates": templates_by_id,
    }


def _run_with_heartbeat(
    queue: QueueRepository,
    job: JobRecord,
    worker_id: str,
    handler: BatchHandler,
    *,
    lease_seconds: float,
    heartbeat_interval: float,
) -> dict[str, Any]:
    """Execute handler while periodically extending the job lease."""
    done = threading.Event()
    stale_error: list[StaleFencingTokenError] = []

    def _beat() -> None:
        while not done.wait(timeout=heartbeat_interval):
            try:
                queue.heartbeat(
                    job.id,
                    worker_id,
                    job.fencing_token,
                    lease_seconds=lease_seconds,
                )
            except StaleFencingTokenError as exc:
                stale_error.append(exc)
                return

    thread: threading.Thread | None = None
    if heartbeat_interval > 0:
        thread = threading.Thread(target=_beat, daemon=True)
        thread.start()

    try:
        result = handler(job)
    finally:
        done.set()
        if thread is not None:
            thread.join(timeout=1.0)

    if stale_error:
        raise stale_error[0]
    return result


def process_once(
    queue: QueueRepository,
    worker_id: str,
    *,
    handler: BatchHandler = default_process_logs,
    lease_seconds: float = 15.0,
    base_backoff_seconds: float = 1.0,
    max_backoff_seconds: float = 30.0,
    heartbeat_interval: float | None = None,
    limit: int = 1,
) -> int:
    """Reap expired leases, claim up to limit ready jobs, and process them."""
    queue.reap_expired_leases()
    claimed = queue.claim_batch(worker_id, limit=limit, lease_seconds=lease_seconds)
    if not claimed:
        return 0

    beat_every = (
        heartbeat_interval
        if heartbeat_interval is not None
        else max(0.2, lease_seconds / 3.0)
    )

    processed_count = 0
    for job in claimed:
        try:
            summary = _run_with_heartbeat(
                queue,
                job,
                worker_id,
                handler,
                lease_seconds=lease_seconds,
                heartbeat_interval=beat_every,
            )
            queue.complete(job.id, worker_id, job.fencing_token, summary)
            processed_count += 1
        except StaleFencingTokenError:
            logger.warning(
                "Lost fencing token on job=%s worker=%s token=%s; skipping write",
                job.id,
                worker_id,
                job.fencing_token,
            )
        except Exception as exc:
            try:
                queue.fail(
                    job.id,
                    worker_id,
                    job.fencing_token,
                    f"{type(exc).__name__}: {exc}",
                    base_backoff_seconds=base_backoff_seconds,
                    max_backoff_seconds=max_backoff_seconds,
                )
            except StaleFencingTokenError:
                logger.warning(
                    "Lost fencing token during fail() on job=%s worker=%s",
                    job.id,
                    worker_id,
                )
    return processed_count


def run_worker(
    queue: QueueRepository,
    *,
    worker_id: str | None = None,
    settings: Settings | None = None,
    handler: BatchHandler = default_process_logs,
    stop_event: threading.Event | None = None,
) -> None:
    """Continuously poll and process batches until stop_event is signaled."""
    cfg = settings or Settings.from_env()
    resolved_worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
    stop = stop_event or threading.Event()

    while not stop.is_set():
        worked = process_once(
            queue,
            resolved_worker_id,
            handler=handler,
            lease_seconds=cfg.lease_seconds,
            base_backoff_seconds=cfg.base_backoff_seconds,
            max_backoff_seconds=cfg.max_backoff_seconds,
        )
        if worked == 0:
            stop.wait(timeout=cfg.worker_poll_seconds)


def main() -> None:
    """CLI entrypoint for running a standalone TracePulse worker process."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    cfg = Settings.from_env()
    if not cfg.database_url:
        raise RuntimeError("DATABASE_URL must be set to run tracepulse.worker")

    queue = PostgresQueue(cfg.database_url)
    queue.ensure_schema()
    stop_event = threading.Event()

    def _handle_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    try:
        parser = DrainLogParser()
        run_worker(
            queue,
            settings=cfg,
            handler=lambda job: drain_process_logs(job, parser=parser),
            stop_event=stop_event,
        )
    finally:
        queue.close()


if __name__ == "__main__":
    main()
