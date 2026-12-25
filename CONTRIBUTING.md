# Contributing to TracePulse

Thank you for your interest in contributing to TracePulse! Bug reports, test improvements, documentation fixes, and focused pull requests are welcome.

## Development Setup

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
pip install --no-deps -e .
```

## Running Tests

### Unit and API tests (no external services required)

```bash
pytest -v
```

Tests marked `postgres` and `redis` are skipped automatically when `DATABASE_URL` and `REDIS_URL` are not set.

### Integration & chaos tests (PostgreSQL 16 + Redis 7)

Set both environment variables to run the full suite, including `SIGKILL` lease-recovery chaos tests and atomic Redis Lua concurrency tests:

```bash
export DATABASE_URL="postgresql://tracepulse:tracepulse_test_password@localhost:5432/tracepulse_test"
export REDIS_URL="redis://localhost:6379/0"
pytest -v
```

GitHub Actions (`.github/workflows/ci.yml`) runs this full suite automatically on Python 3.11 and 3.12 against `postgres:16` and `redis:7` service containers.

## Submitting Pull Requests

1. Fork the repository and create a focused branch from `main`.
2. Add or update unit tests for any behavioral change.
3. Ensure `pytest -v` passes locally (and CI passes on the PR).
4. Keep PR descriptions concise with the motivation, changes made, and how you tested them.

## License

By contributing to TracePulse, you agree that your contributions will be licensed under the [MIT License](LICENSE).
