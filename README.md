# TracePulse

Crash-safe background job queue + hybrid log-anomaly & root-cause engine.

## Architecture (Week 1 — Durable Queue Core)

- **PostgreSQL `FOR UPDATE SKIP LOCKED` Queue (`src/tracepulse/queue/postgres_queue.py`)**: Multi-worker safe batch claiming without lock contention.
- **Monotonic Fencing Tokens**: Every lease claim atomically increments `fencing_token`; heartbeats, completions, and failure transitions validate the active token so slow/frozen zombie workers cannot overwrite reclaimed jobs.
- **Content-Hash Idempotency**: `POST /v1/ingest` hashes `(tenant_id, raw_logs)` via SHA-256 into `jobs.content_sha256` (`UNIQUE`) and writes idempotently to `processed_batches`.
- **Backoff & Dead-Letter Queue (DLQ)**: Exponential backoff with bounded jitter, transitioning poison batches to `DEAD` after `max_attempts`, with `GET /v1/dlq` and `POST /v1/dlq/{job_id}/replay`.

## Local Setup vs. Kaggle Runner

- **Local 8 GB laptop (unit & API tests):** Uses an in-memory unit-test double (`InMemoryQueue`) when `DATABASE_URL` is not set locally. PostgreSQL chaos tests are explicitly gated behind `DATABASE_URL`.
- **Kaggle / CI (`DATABASE_URL` set):** Runs full PostgreSQL 16 integration and multi-process `SIGKILL` crash-recovery chaos tests (`pytest -v`).

```bash
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
.venv\Scripts\pytest -v
```

## Data Files

Place raw datasets in `data/raw/`. Log files and ZIP archives are excluded from Git via `.gitignore`.
