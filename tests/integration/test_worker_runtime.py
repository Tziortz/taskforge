import os
import time
from uuid import uuid4

import pytest

from app.db.connection import get_connection
from app.jobs.repository import create_job
from app.workers.registry import TaskRegistry
from app.workers.runtime import Worker


@pytest.fixture
def worker_job_ids(monkeypatch):
    database_url = os.getenv("TASKFORGE_TEST_DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "Set TASKFORGE_TEST_DATABASE_URL to a dedicated test database URL."
        )

    monkeypatch.setenv("DATABASE_URL", database_url)

    ids = []
    yield ids

    if ids:
        with get_connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM jobs WHERE id = ANY(%s)", (ids,))


def make_worker_job(job_ids, max_attempts=3):
    with get_connection() as conn:
        job = create_job(
            conn,
            task_name="pytest_worker_task",
            payload={"value": str(uuid4())},
            idempotency_key=f"pytest-worker-{uuid4()}",
            priority=2147483647,
            max_attempts=max_attempts,
        )

        job_ids.append(job["id"])
        return job


def fetch_job(job_id):
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, attempts, last_error, result,
                   lease_expires_at, locked_by
            FROM jobs
            WHERE id = %s
            """,
            (job_id,),
        )
        return cur.fetchone()


def test_worker_completes_successful_job(worker_job_ids):
    job = make_worker_job(worker_job_ids)

    registry = TaskRegistry()
    registry.register(
        "pytest_worker_task",
        lambda payload: {"processed": payload["value"]},
    )

    worker = Worker(
        "pytest-success-worker",
        registry,
        lease_seconds=10,
    )

    assert worker.run_once() is True

    stored = fetch_job(job["id"])

    assert stored["status"] == "succeeded"
    assert stored["result"] == {"processed": job["payload"]["value"]}
    assert stored["locked_by"] is None


def test_worker_failure_schedules_retry(worker_job_ids):
    job = make_worker_job(worker_job_ids)

    registry = TaskRegistry()

    def failing_handler(payload):
        raise RuntimeError("intentional test failure")

    registry.register("pytest_worker_task", failing_handler)

    worker = Worker(
        "pytest-failure-worker",
        registry,
        lease_seconds=10,
        base_retry_delay_seconds=0,
        max_retry_delay_seconds=1,
    )

    assert worker.run_once() is True

    stored = fetch_job(job["id"])

    assert stored["status"] == "queued"
    assert stored["attempts"] == 1
    assert "intentional test failure" in stored["last_error"]
    assert stored["locked_by"] is None


def test_worker_handles_missing_handler(worker_job_ids):
    job = make_worker_job(worker_job_ids)

    registry = TaskRegistry()

    worker = Worker(
        "pytest-missing-handler-worker",
        registry,
        lease_seconds=10,
        base_retry_delay_seconds=0,
        max_retry_delay_seconds=1,
    )

    assert worker.run_once() is True

    stored = fetch_job(job["id"])

    assert stored["status"] == "queued"
    assert stored["attempts"] == 1
    assert "No handler registered" in stored["last_error"]
    assert stored["locked_by"] is None


def test_worker_renews_lease_during_long_running_handler(worker_job_ids):
    job = make_worker_job(worker_job_ids)

    registry = TaskRegistry()

    def slow_handler(payload):
        # The lease is only three seconds. The handler takes longer.
        time.sleep(3.5)
        return {"finished": True}

    registry.register("pytest_worker_task", slow_handler)

    worker = Worker(
        "pytest-heartbeat-worker",
        registry,
        lease_seconds=3,
    )

    assert worker.run_once() is True

    stored = fetch_job(job["id"])

    assert stored["status"] == "succeeded"
    assert stored["result"] == {"finished": True}
    assert stored["locked_by"] is None
