import pytest

from app.workers.registry import TaskRegistry


def test_register_and_get_handler():
    registry = TaskRegistry()

    def handler(payload):
        return {"received": payload}

    registry.register("send_email", handler)

    assert registry.get("send_email") is handler


def test_duplicate_registration_is_rejected():
    registry = TaskRegistry()

    def first(payload):
        return None

    def second(payload):
        return None

    registry.register("send_email", first)

    with pytest.raises(ValueError, match="already registered"):
        registry.register("send_email", second)


def test_registration_can_explicitly_replace_handler():
    registry = TaskRegistry()

    def first(payload):
        return None

    def second(payload):
        return {"replaced": True}

    registry.register("send_email", first)
    registry.register("send_email", second, replace=True)

    assert registry.get("send_email") is second


def test_invalid_task_name_is_rejected():
    registry = TaskRegistry()

    with pytest.raises(ValueError):
        registry.register(" ", lambda payload: None)


def test_non_callable_handler_is_rejected():
    registry = TaskRegistry()

    with pytest.raises(TypeError):
        registry.register("send_email", "not callable")


def test_registered_tasks_are_sorted():
    registry = TaskRegistry()

    registry.register("z_task", lambda payload: None)
    registry.register("a_task", lambda payload: None)

    assert registry.registered_tasks() == ("a_task", "z_task")


def test_missing_handler_returns_none():
    registry = TaskRegistry()

    assert registry.get("unknown_task") is None
