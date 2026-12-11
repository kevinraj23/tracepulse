"""Runtime configuration loaded from environment variables."""

from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    """Configuration values for the TracePulse API and worker processes."""

    database_url: str | None
    lease_seconds: float
    max_attempts: int
    base_backoff_seconds: float
    max_backoff_seconds: float
    worker_poll_seconds: float
    allow_inmemory_dev: bool

    @classmethod
    def from_env(cls) -> "Settings":
        """Build Settings from process environment variables."""
        db_url = os.getenv("DATABASE_URL")
        db_url = db_url.strip() if db_url else None
        return cls(
            database_url=db_url,
            lease_seconds=float(os.getenv("TRACEPULSE_LEASE_SECONDS", "15.0")),
            max_attempts=int(os.getenv("TRACEPULSE_MAX_ATTEMPTS", "3")),
            base_backoff_seconds=float(os.getenv("TRACEPULSE_BASE_BACKOFF_SECONDS", "1.0")),
            max_backoff_seconds=float(os.getenv("TRACEPULSE_MAX_BACKOFF_SECONDS", "30.0")),
            worker_poll_seconds=float(os.getenv("TRACEPULSE_WORKER_POLL_SECONDS", "0.25")),
            allow_inmemory_dev=os.getenv("TRACEPULSE_ALLOW_INMEMORY", "0") == "1",
        )
