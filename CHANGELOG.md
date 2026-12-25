# Changelog

All notable changes to TracePulse will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-25

### Added
- PostgreSQL `FOR UPDATE SKIP LOCKED` durable job queue (`src/tracepulse/queue/postgres_queue.py`) with monotonic fencing tokens, lease expiration/reaping, exponential backoff with bounded jitter, and Dead-Letter Queue (`GET /v1/dlq`, `POST /v1/dlq/{job_id}/replay`).
- Content-hash idempotency (`SHA-256` on `(tenant_id, raw_logs)`) for `POST /v1/ingest`.
- Atomic per-tenant Redis Lua token-bucket rate limiter (`src/tracepulse/ratelimit.py`) with in-memory fallback and HTTP `429 Retry-After` responses.
- Deterministic Drain3-based log template parser (`src/tracepulse/parsing/drain_parser.py`) producing worker-independent `template_id` hashes for HDFS, Linux, and generic logs.
- Session-level `IsolationForest` anomaly detector (`src/tracepulse/anomaly/session_detector.py`) and Loghub evaluation scripts (`benchmarks/eval_parsing.py`, `benchmarks/eval_anomaly.py`).
- Unit tests, multi-process `SIGKILL` PostgreSQL crash-recovery chaos tests, and Redis Lua concurrency tests.
- GitHub Actions CI workflow (Python 3.11 & 3.12 with `postgres:16` and `redis:7`), `Dockerfile`, `docker-compose.yml`, `CONTRIBUTING.md`, and MIT `LICENSE`.
