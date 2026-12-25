# TracePulse

[![CI](https://github.com/kevinraj23/tracepulse/actions/workflows/ci.yml/badge.svg)](https://github.com/kevinraj23/tracepulse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)

Crash-safe background job queue + hybrid log-anomaly & root-cause engine.

> **Installation note:** Install directly from this repository (`git clone` + `pip install -e .`) or run via Docker Compose. This project is not published on PyPI under the name `tracepulse` (that PyPI name belongs to an unrelated project).

## Architecture

### Week 1 — Durable Queue Core
- **PostgreSQL `FOR UPDATE SKIP LOCKED` Queue (`src/tracepulse/queue/postgres_queue.py`)**: Multi-worker safe batch claiming without lock contention.
- **Monotonic Fencing Tokens**: Every lease claim atomically increments `fencing_token`; heartbeats, completions, and failure transitions validate the active token so slow/frozen zombie workers cannot overwrite reclaimed jobs.
- **Content-Hash Idempotency**: `POST /v1/ingest` hashes `(tenant_id, raw_logs)` via SHA-256 into `jobs.content_sha256` (`UNIQUE`) and writes idempotently to `processed_batches`.
- **Backoff & Dead-Letter Queue (DLQ)**: Exponential backoff with bounded jitter, transitioning poison batches to `DEAD` after `max_attempts`, with `GET /v1/dlq` and `POST /v1/dlq/{job_id}/replay`.

### Week 2 — Rate Limiting, Log Parsing, Anomaly Detection & Benchmarks
- **Per-Tenant Token-Bucket Rate Limiter (`src/tracepulse/ratelimit.py`)**: Atomic Redis Lua token-bucket limiter (plus `InMemoryTokenBucketLimiter` for local dev/unit tests) returning HTTP `429` with `Retry-After`.
- **Deterministic Log Template Parser (`src/tracepulse/parsing/drain_parser.py`)**: Drain3-based parser producing stable, worker-independent `template_id` hashes for HDFS, Linux, and generic logs.
- **Session Anomaly Detector (`src/tracepulse/anomaly/session_detector.py`)**: Groups events by session/block ID and flags structural outliers and unseen failure templates using `scikit-learn` `IsolationForest`.
- **Loghub Benchmark Scripts (`benchmarks/`)**: Evaluation scripts (`eval_parsing.py`, `eval_anomaly.py`) for ground-truth Loghub datasets (grouping accuracy and session anomaly evaluation).

## Quickstart with Docker Compose

Run the full stack (`postgres:16`, `redis:7`, FastAPI API, and background worker):

```bash
git clone https://github.com/kevinraj23/tracepulse.git
cd tracepulse
docker compose up --build
```

Verify the API:

```bash
curl http://localhost:8000/healthz
curl -X POST http://localhost:8000/v1/ingest \
  -H "Content-Type: application/json" \
  -d '{"tenant_id": "demo", "raw_logs": ["081109 203615 148 INFO dfs.DataNode: Receiving block blk_101"]}'
```

## Local Setup & Testing

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
pip install --no-deps -e .
pytest -v
```

- **Local (no external services):** Uses `InMemoryQueue` and `InMemoryTokenBucketLimiter` for unit and FastAPI contract tests; `postgres` and `redis` integration tests are skipped cleanly when `DATABASE_URL` / `REDIS_URL` are unset.
- **CI / Kaggle (`DATABASE_URL` & `REDIS_URL` set):** GitHub Actions runs the full suite on Python 3.11 and 3.12 against `postgres:16` and `redis:7`, including multi-process `SIGKILL` lease-recovery chaos tests and atomic Redis Lua concurrency tests.

## Data Files

Place raw datasets in `data/raw/`. Log files and ZIP archives are excluded from Git via `.gitignore`.

## Changelog & Contributing

- See [CHANGELOG.md](CHANGELOG.md) for release notes.
- See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, test commands, and pull request guidelines.

## License

This project is licensed under the [MIT License](LICENSE).
