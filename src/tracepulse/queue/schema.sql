CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    content_sha256 TEXT NOT NULL UNIQUE,
    raw_logs JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'DEAD')) DEFAULT 'PENDING',
    fencing_token BIGINT NOT NULL DEFAULT 0,
    worker_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_pending_ready
    ON jobs (status, next_run_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_jobs_running_lease
    ON jobs (lease_expires_at)
    WHERE status = 'RUNNING';

CREATE INDEX IF NOT EXISTS idx_jobs_dead_updated
    ON jobs (updated_at DESC)
    WHERE status = 'DEAD';

CREATE TABLE IF NOT EXISTS processed_batches (
    job_id UUID PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    content_sha256 TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    fencing_token BIGINT NOT NULL,
    worker_id TEXT NOT NULL,
    line_count INT NOT NULL,
    summary JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
