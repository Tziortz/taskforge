from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


def create_job(
    conn: psycopg.Connection,
    task_name: str,
    payload: dict[str, Any],
    idempotency_key: str | None = None,
    priority: int = 0,
    max_attempts: int = 3,
) -> dict[str, Any]:
    """Insert a job, returning the existing job for duplicate idempotency keys."""

    if not isinstance(task_name, str) or not task_name.strip():
        raise ValueError("task_name must be a non-empty string")

    if not isinstance(payload, dict):
        raise TypeError("payload must be a dictionary")

    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            INSERT INTO jobs (
                id, task_name, payload, idempotency_key, priority, max_attempts
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (idempotency_key)
                WHERE idempotency_key IS NOT NULL
            DO NOTHING
            RETURNING *
            """,
            (
                uuid4(),
                task_name,
                Jsonb(payload),
                idempotency_key,
                priority,
                max_attempts,
            ),
        )

        job = cur.fetchone()

        if job is not None:
            return job

        if idempotency_key is None:
            raise RuntimeError("Job insertion returned no result")

        cur.execute(
            "SELECT * FROM jobs WHERE idempotency_key = %s",
            (idempotency_key,),
        )

        job = cur.fetchone()

        if job is None:
            raise RuntimeError("Could not retrieve existing idempotent job")

        return job


def claim_job(
    conn: psycopg.Connection,
    worker_id: str,
    lease_seconds: int = 30,
) -> dict[str, Any] | None:
    """Atomically claim an available job and assign a new lease."""

    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string")

    if lease_seconds < 1:
        raise ValueError("lease_seconds must be at least 1")

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            WITH candidate AS (
                SELECT id
                FROM jobs
                WHERE status = 'queued'
                  AND available_at <= NOW()
                  AND attempts < max_attempts
                ORDER BY priority DESC, available_at ASC, created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs AS j
            SET
                status = 'running',
                attempts = j.attempts + 1,
                locked_by = %s,
                lease_expires_at = NOW() + (%s * INTERVAL '1 second'),
                lease_token = gen_random_uuid(),
                lease_generation = j.lease_generation + 1,
                started_at = COALESCE(j.started_at, NOW()),
                updated_at = NOW()
            FROM candidate
            WHERE j.id = candidate.id
            RETURNING j.*
            """,
            (worker_id, lease_seconds),
        )

        return cur.fetchone()


def complete_job(
    conn: psycopg.Connection,
    job_id: UUID,
    worker_id: str,
    lease_token: UUID,
    lease_generation: int,
    result: dict[str, Any] | None = None,
) -> bool:
    """
    Complete a job only if the caller still owns its unexpired lease.

    Returns False when the lease is expired, stale, or belongs to
    another worker. The caller controls the transaction.
    """

    if not isinstance(result, (dict, type(None))):
        raise TypeError("result must be a dictionary or None")

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET
                status = 'succeeded',
                result = %s,
                locked_by = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                completed_at = NOW(),
                updated_at = NOW()
            WHERE id = %s
              AND status = 'running'
              AND locked_by = %s
              AND lease_token = %s
              AND lease_generation = %s
              AND lease_expires_at > NOW()
            """,
            (
                Jsonb(result) if result is not None else None,
                job_id,
                worker_id,
                lease_token,
                lease_generation,
            ),
        )

        return cur.rowcount == 1


def recover_expired_jobs(conn: psycopg.Connection) -> int:
    """
    Recover expired leases.

    Jobs with attempts remaining return to queued status.
    Jobs that exhausted their attempts become dead.

    Returns the number of recovered jobs.
    """

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET
                status = CASE
                    WHEN attempts >= max_attempts THEN 'dead'
                    ELSE 'queued'
                END,
                locked_by = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                available_at = CASE
                    WHEN attempts >= max_attempts THEN available_at
                    ELSE NOW()
                END,
                last_error = 'Worker lease expired',
                completed_at = CASE
                    WHEN attempts >= max_attempts THEN NOW()
                    ELSE NULL
                END,
                updated_at = NOW()
            WHERE status = 'running'
              AND lease_expires_at <= NOW()
            RETURNING id
            """,
        )

        return len(cur.fetchall())


def fail_job(
    conn: psycopg.Connection,
    job_id,
    worker_id: str,
    lease_token,
    lease_generation: int,
    error: str,
    base_delay_seconds: float = 5.0,
    max_delay_seconds: float = 300.0,
) -> bool:
    """Record a job failure and schedule a retry or mark it dead.

    Only the current owner of an unexpired lease may report failure.
    Retry delays grow exponentially and are capped by max_delay_seconds.
    The caller controls the transaction.
    """

    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string")

    if not isinstance(error, str) or not error.strip():
        raise ValueError("error must be a non-empty string")

    if (
        isinstance(base_delay_seconds, bool)
        or not isinstance(base_delay_seconds, (int, float))
        or isinstance(max_delay_seconds, bool)
        or not isinstance(max_delay_seconds, (int, float))
        or not (0 <= base_delay_seconds <= max_delay_seconds)
        or max_delay_seconds <= 0
    ):
        raise ValueError(
            "delays must be numeric, non-negative, and max_delay_seconds "
            "must be greater than zero and at least base_delay_seconds"
        )

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET
                status = CASE
                    WHEN attempts >= max_attempts THEN 'dead'
                    ELSE 'queued'
                END,
                available_at = CASE
                    WHEN attempts >= max_attempts THEN available_at
                    ELSE NOW() + (
                        LEAST(
                            %s * POWER(2, attempts - 1),
                            %s
                        ) * INTERVAL '1 second'
                    )
                END,
                locked_by = NULL,
                lease_expires_at = NULL,
                lease_token = NULL,
                last_error = %s,
                updated_at = NOW(),
                completed_at = CASE
                    WHEN attempts >= max_attempts THEN NOW()
                    ELSE NULL
                END
            WHERE
                id = %s
                AND status = 'running'
                AND locked_by = %s
                AND lease_token = %s
                AND lease_generation = %s
                AND lease_expires_at > NOW()
            """,
            (
                base_delay_seconds,
                max_delay_seconds,
                error,
                job_id,
                worker_id,
                lease_token,
                lease_generation,
            ),
        )

        return cur.rowcount == 1


def renew_lease(
    conn: psycopg.Connection,
    job_id: UUID,
    worker_id: str,
    lease_token: UUID,
    lease_generation: int,
    lease_seconds: int = 30,
) -> bool:
    """Extend the current worker's unexpired lease.

    The lease token and generation remain unchanged.
    Returns False if the lease is expired or ownership is stale.
    The caller controls the transaction.
    """

    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ValueError("worker_id must be a non-empty string")

    if (
        isinstance(lease_seconds, bool)
        or not isinstance(lease_seconds, int)
        or lease_seconds < 1
    ):
        raise ValueError("lease_seconds must be a positive integer")

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET
                lease_expires_at = clock_timestamp() + (%s * INTERVAL '1 second'),
                updated_at = clock_timestamp()
            WHERE
                id = %s
                AND status = 'running'
                AND locked_by = %s
                AND lease_token = %s
                AND lease_generation = %s
                AND lease_expires_at > clock_timestamp()
            """,
            (
                lease_seconds,
                job_id,
                worker_id,
                lease_token,
                lease_generation,
            ),
        )

        return cur.rowcount == 1
