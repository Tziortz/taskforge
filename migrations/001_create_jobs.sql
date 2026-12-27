
BEGIN;

CREATE TABLE jobs (
    id UUID PRIMARY KEY,

    task_name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'queued'
        CHECK (status IN (
            'queued',
            'running',
            'succeeded',
            'dead'
        )),

    priority INTEGER NOT NULL DEFAULT 0,

    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,

    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    locked_by VARCHAR(255),
    lease_expires_at TIMESTAMPTZ,

    idempotency_key VARCHAR(255),

    result JSONB,
    last_error TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,

    CONSTRAINT valid_attempts
        CHECK (attempts >= 0 AND max_attempts > 0),

    CONSTRAINT valid_payload
        CHECK (jsonb_typeof(payload) = 'object'),

    CONSTRAINT valid_lease
        CHECK (
            (status = 'running')
            =
            (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)
        )
);

CREATE UNIQUE INDEX uq_jobs_idempotency
    ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_jobs_pending
    ON jobs (priority DESC, available_at ASC, created_at ASC)
    WHERE status = 'queued';

CREATE INDEX idx_jobs_expired_leases
    ON jobs (lease_expires_at)
    WHERE status = 'running';

COMMIT;
