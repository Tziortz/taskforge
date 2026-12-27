
BEGIN;

ALTER TABLE jobs
    ADD COLUMN lease_token UUID,
    ADD COLUMN lease_generation BIGINT NOT NULL DEFAULT 0;

ALTER TABLE jobs
    ADD CONSTRAINT valid_lease_generation
    CHECK (lease_generation >= 0);

ALTER TABLE jobs
    DROP CONSTRAINT valid_lease;

ALTER TABLE jobs
    ADD CONSTRAINT valid_lease
    CHECK (
        (status = 'running')
        =
        (
            locked_by IS NOT NULL
            AND lease_expires_at IS NOT NULL
            AND lease_token IS NOT NULL
        )
    );

COMMIT;

