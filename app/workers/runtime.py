import logging
from collections.abc import Callable
from threading import Event, Thread
from typing import Any

import psycopg

from app.db.connection import get_connection
from app.jobs.repository import (
    claim_job,
    complete_job,
    fail_job,
    renew_lease,
)
from app.workers.registry import TaskRegistry

logger = logging.getLogger(__name__)

ConnectionFactory = Callable[[], psycopg.Connection]


class Worker:
    """Execute one job at a time while maintaining its lease."""

    def __init__(
        self,
        worker_id: str,
        registry: TaskRegistry,
        *,
        connection_factory: ConnectionFactory = get_connection,
        lease_seconds: int = 30,
        poll_interval: float = 1.0,
        base_retry_delay_seconds: float = 5.0,
        max_retry_delay_seconds: float = 300.0,
    ) -> None:
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")

        if not isinstance(registry, TaskRegistry):
            raise TypeError("registry must be a TaskRegistry")

        if (
            isinstance(lease_seconds, bool)
            or not isinstance(lease_seconds, int)
            or lease_seconds < 3
        ):
            raise ValueError("lease_seconds must be an integer of at least 3")

        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")

        self.worker_id = worker_id
        self.registry = registry
        self.connection_factory = connection_factory
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.base_retry_delay_seconds = base_retry_delay_seconds
        self.max_retry_delay_seconds = max_retry_delay_seconds

    def run_once(self) -> bool:
        """Claim and execute one job. Return False when no job is available."""

        with self.connection_factory() as conn:
            job = claim_job(
                conn,
                self.worker_id,
                lease_seconds=self.lease_seconds,
            )

        if job is None:
            return False

        task_name = job["task_name"]
        handler = self.registry.get(task_name)

        if handler is None:
            self._fail(
                job,
                f"No handler registered for task: {task_name}",
            )
            return True

        lease_lost = Event()
        heartbeat_stop = Event()

        heartbeat = Thread(
            target=self._heartbeat,
            args=(job, heartbeat_stop, lease_lost),
            name=f"{self.worker_id}-heartbeat",
            daemon=True,
        )

        heartbeat.start()

        try:
            # Handlers run without an open database transaction.
            result = handler(job["payload"])

            if result is not None and not isinstance(result, dict):
                raise TypeError("Task handler must return a dictionary or None")

        except Exception as exc:
            heartbeat_stop.set()
            heartbeat.join()

            if lease_lost.is_set():
                logger.warning(
                    "Worker %s lost lease for job %s; failure not recorded",
                    self.worker_id,
                    job["id"],
                )
                return True

            error = f"{type(exc).__name__}: {exc}"
            logger.exception(
                "Task %s failed for job %s",
                task_name,
                job["id"],
            )
            self._fail(job, error)
            return True

        heartbeat_stop.set()
        heartbeat.join()

        if lease_lost.is_set():
            logger.warning(
                "Worker %s lost lease for job %s; completion not recorded",
                self.worker_id,
                job["id"],
            )
            return True

        with self.connection_factory() as conn:
            completed = complete_job(
                conn,
                job["id"],
                self.worker_id,
                job["lease_token"],
                job["lease_generation"],
                result,
            )

        if not completed:
            logger.warning(
                "Worker %s could not complete job %s: lease ownership rejected",
                self.worker_id,
                job["id"],
            )

        return True

    def run_forever(self, stop_event: Event | None = None) -> None:
        """Poll continuously until the supplied stop event is set."""

        stop = stop_event or Event()

        logger.info("Worker %s started", self.worker_id)

        while not stop.is_set():
            try:
                processed = self.run_once()

                if not processed:
                    stop.wait(self.poll_interval)

            except Exception:
                logger.exception("Worker %s encountered an error", self.worker_id)
                stop.wait(self.poll_interval)

        logger.info("Worker %s stopped", self.worker_id)

    def _heartbeat(
        self,
        job: dict[str, Any],
        stop_event: Event,
        lease_lost: Event,
    ) -> None:
        """Renew a job lease periodically using independent connections."""

        interval = self.lease_seconds / 3

        while not stop_event.wait(interval):
            try:
                with self.connection_factory() as conn:
                    renewed = renew_lease(
                        conn,
                        job["id"],
                        self.worker_id,
                        job["lease_token"],
                        job["lease_generation"],
                        lease_seconds=self.lease_seconds,
                    )

                if not renewed:
                    lease_lost.set()
                    logger.warning(
                        "Lease ownership lost for job %s",
                        job["id"],
                    )
                    return

            except Exception:
                lease_lost.set()
                logger.exception(
                    "Heartbeat failed for job %s",
                    job["id"],
                )
                return

    def _fail(self, job: dict[str, Any], error: str) -> None:
        """Record a failure if this worker still owns the lease."""

        with self.connection_factory() as conn:
            failed = fail_job(
                conn,
                job["id"],
                self.worker_id,
                job["lease_token"],
                job["lease_generation"],
                error,
                base_delay_seconds=self.base_retry_delay_seconds,
                max_delay_seconds=self.max_retry_delay_seconds,
            )

        if not failed:
            logger.warning(
                "Worker %s could not record failure for job %s: "
                "lease ownership rejected",
                self.worker_id,
                job["id"],
            )
