import os
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from app.db.connection import get_connection
from app.jobs.repository import (
    claim_job,
    complete_job,
    create_job,
    fail_job,
    recover_expired_jobs,
)


@pytest.fixture(scope="module", autouse=True)
def configure_test_database():
    database_url = os.getenv("TASKFORGE_TEST_DATABASE_URL")

    if not database_url:
        pytest.fail(
            "Set TASKFORGE_TEST_DATABASE_URL to a dedicated test database URL."
        )

    os.environ["DATABASE_URL"] = database_url


@pytest.fixture
def job_ids():
    ids = []
    yield ids

    if ids:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM jobs WHERE id = ANY(%s)",
                (ids,),
            )


def make_job(job_ids, max_attempts=3):
    with get_connection() as conn:
        job = create_job(
            conn,
            task_name="pytest_integration",
            payload={"test": str(uuid4())},
            idempotency_key=f"pytest-{uuid4()}",
            priority=2147483647,
            max_attempts=max_attempts,
        )
        job_ids.append(job["id"])
        return job


def test_create_job_and_idempotency(job_ids):
    key = f"idempotency-{uuid4()}"

    with get_connection() as conn:
        first = create_job(
            conn,
            "pytest_idempotency",
            {"value": 1},
            idempotency_key=key,
        )

        second = create_job(
            conn,
            "pytest_idempotency_duplicate",
            {"value": 2},
            idempotency_key=key,
        )

        job_ids.append(first["id"])

        assert first["id"] == second["id"]
        assert second["task_name"] == "pytest_idempotency"


def test_concurrent_workers_claim_different_jobs(job_ids):
    first = make_job(job_ids)
    second = make_job(job_ids)

    barrier = Barrier(2)

    def worker(worker_id):
        with get_connection() as conn:
            barrier.wait(timeout=10)
            job = claim_job(conn, worker_id, lease_seconds=30)
            conn.commit()
            return job

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(worker, "pytest-worker-1"),
            executor.submit(worker, "pytest-worker-2"),
        ]
        claimed = [future.result(timeout=20) for future in futures]

    assert all(claimed)
    assert len({job["id"] for job in claimed}) == 2
    assert {job["id"] for job in claimed} == {
        first["id"],
        second["id"],
    }


def test_current_lease_owner_can_complete_job(job_ids):
    job = make_job(job_ids)

    with get_connection() as conn:
        claim = claim_job(conn, "completion-worker", lease_seconds=30)
        assert claim is not None
        assert claim["id"] == job["id"]
        conn.commit()

    with get_connection() as conn:
        completed = complete_job(
            conn,
            job["id"],
            "completion-worker",
            claim["lease_token"],
            claim["lease_generation"],
            {"success": True},
        )
        assert completed is True
        conn.commit()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT status, result FROM jobs WHERE id = %s",
            (job["id"],),
        )
        row = cur.fetchone()

    assert row["status"] == "succeeded"
    assert row["result"] == {"success": True}


def test_expired_lease_is_rejected_and_recovered(job_ids):
    job = make_job(job_ids)

    with get_connection() as conn:
        claim = claim_job(conn, "expired-worker", lease_seconds=1)
        assert claim is not None
        assert claim["id"] == job["id"]
        conn.commit()

    time.sleep(1.2)

    with get_connection() as conn:
        completed = complete_job(
            conn,
            job["id"],
            "expired-worker",
            claim["lease_token"],
            claim["lease_generation"],
        )
        assert completed is False
        conn.rollback()

    with get_connection() as conn:
        recover_expired_jobs(conn)
        conn.commit()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT status, locked_by, lease_token "
            "FROM jobs WHERE id = %s",
            (job["id"],),
        )
        row = cur.fetchone()

    assert row["status"] == "queued"
    assert row["locked_by"] is None
    assert row["lease_token"] is None


def test_fencing_rejects_stale_worker(job_ids):
    job = make_job(job_ids)

    with get_connection() as conn:
        worker_a = claim_job(conn, "fencing-worker-A", lease_seconds=1)
        assert worker_a is not None
        assert worker_a["id"] == job["id"]
        conn.commit()

    time.sleep(1.2)

    with get_connection() as conn:
        recover_expired_jobs(conn)
        conn.commit()

    with get_connection() as conn:
        worker_b = claim_job(conn, "fencing-worker-B", lease_seconds=30)
        assert worker_b is not None
        assert worker_b["id"] == job["id"]
        conn.commit()

    assert worker_b["lease_generation"] > worker_a["lease_generation"]

    with get_connection() as conn:
        stale_result = complete_job(
            conn,
            job["id"],
            "fencing-worker-A",
            worker_a["lease_token"],
            worker_a["lease_generation"],
        )
        assert stale_result is False
        conn.rollback()

    with get_connection() as conn:
        valid_result = complete_job(
            conn,
            job["id"],
            "fencing-worker-B",
            worker_b["lease_token"],
            worker_b["lease_generation"],
            {"completed_by": "worker-B"},
        )
        assert valid_result is True
        conn.commit()


def test_failure_schedules_retry(job_ids):
    job = make_job(job_ids, max_attempts=3)

    with get_connection() as conn:
        claim = claim_job(conn, "retry-worker", lease_seconds=30)
        assert claim is not None
        assert claim["id"] == job["id"]
        conn.commit()

    with get_connection() as conn:
        failed = fail_job(
            conn,
            job["id"],
            "retry-worker",
            claim["lease_token"],
            claim["lease_generation"],
            "Temporary service failure",
            base_delay_seconds=2,
            max_delay_seconds=10,
        )
        assert failed is True
        conn.commit()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, attempts, available_at, last_error,
                   locked_by, lease_token
            FROM jobs WHERE id = %s
            """,
            (job["id"],),
        )
        row = cur.fetchone()

    assert row["status"] == "queued"
    assert row["attempts"] == 1
    assert row["last_error"] == "Temporary service failure"
    assert row["available_at"] > job["created_at"]
    assert row["locked_by"] is None
    assert row["lease_token"] is None


def test_failure_exhaustion_marks_job_dead(job_ids):
    job = make_job(job_ids, max_attempts=1)

    with get_connection() as conn:
        claim = claim_job(conn, "final-attempt-worker", lease_seconds=30)
        assert claim is not None
        assert claim["id"] == job["id"]
        conn.commit()

    with get_connection() as conn:
        failed = fail_job(
            conn,
            job["id"],
            "final-attempt-worker",
            claim["lease_token"],
            claim["lease_generation"],
            "Permanent processing failure",
        )
        assert failed is True
        conn.commit()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, attempts, last_error, completed_at,
                   locked_by, lease_token
            FROM jobs WHERE id = %s
            """,
            (job["id"],),
        )
        row = cur.fetchone()

    assert row["status"] == "dead"
    assert row["attempts"] == 1
    assert row["last_error"] == "Permanent processing failure"
    assert row["completed_at"] is not None
    assert row["locked_by"] is None
    assert row["lease_token"] is None


def test_stale_worker_cannot_fail_reclaimed_job(job_ids):
    job = make_job(job_ids, max_attempts=3)

    with get_connection() as conn:
        worker_a = claim_job(conn, "retry-worker-A", lease_seconds=1)
        assert worker_a is not None
        assert worker_a["id"] == job["id"]
        conn.commit()

    time.sleep(1.2)

    with get_connection() as conn:
        recovered = recover_expired_jobs(conn)
        assert recovered >= 1
        conn.commit()

    with get_connection() as conn:
        worker_b = claim_job(conn, "retry-worker-B", lease_seconds=30)
        assert worker_b is not None
        assert worker_b["id"] == job["id"]
        conn.commit()

    with get_connection() as conn:
        stale_failure = fail_job(
            conn,
            job["id"],
            "retry-worker-A",
            worker_a["lease_token"],
            worker_a["lease_generation"],
            "Late failure from stale worker",
        )
        assert stale_failure is False
        conn.rollback()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT status, locked_by FROM jobs WHERE id = %s",
            (job["id"],),
        )
        row = cur.fetchone()

    assert row["status"] == "running"
    assert row["locked_by"] == "retry-worker-B"
