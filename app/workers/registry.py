from collections.abc import Callable
from threading import RLock
from typing import Any

TaskHandler = Callable[[dict[str, Any]], dict[str, Any] | None]


class TaskRegistry:
    """Thread-safe registry mapping task names to handler functions."""

    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}
        self._lock = RLock()

    def register(
        self,
        task_name: str,
        handler: TaskHandler,
        *,
        replace: bool = False,
    ) -> None:
        """Register a handler, rejecting duplicate names by default."""

        if not isinstance(task_name, str) or not task_name.strip():
            raise ValueError("task_name must be a non-empty string")

        if not callable(handler):
            raise TypeError("handler must be callable")

        name = task_name.strip()

        with self._lock:
            if name in self._handlers and not replace:
                raise ValueError(f"Handler already registered for task: {name}")

            self._handlers[name] = handler

    def get(self, task_name: str) -> TaskHandler | None:
        """Return the handler for a task, or None if unregistered."""

        with self._lock:
            return self._handlers.get(task_name)

    def registered_tasks(self) -> tuple[str, ...]:
        """Return registered task names."""

        with self._lock:
            return tuple(sorted(self._handlers))
