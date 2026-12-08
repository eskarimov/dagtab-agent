import io
import logging
from unittest.mock import patch
import pytest
from dagtab_agent.boundary import never_crash_pipeline, _safe_agent_log


def test_never_crash_pipeline_swallows_exception():
    @never_crash_pipeline(default_return="fallback")
    def flaky_func():
        raise RuntimeError("Airflow worker failure")
    assert flaky_func() == "fallback"


def test_never_crash_pipeline_re_raises_system_exit():
    @never_crash_pipeline()
    def exit_func():
        raise SystemExit(1)
    with pytest.raises(SystemExit):
        exit_func()


def test_never_crash_pipeline_re_raises_keyboard_interrupt():
    @never_crash_pipeline()
    def interrupt_func():
        raise KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        interrupt_func()


def test_safe_agent_log_does_not_raise():
    # Should not raise even when called
    _safe_agent_log("Test message", level="info")


def test_safe_agent_log_uses_dagtab_prefix_and_handles_closed_streams():
    import dagtab_agent.boundary as boundary_mod

    with patch.object(boundary_mod.log, "warning") as mock_warn:
        _safe_agent_log("Test message", level="warning")
    mock_warn.assert_called_once_with("[DagTab] Test message")

    # Closed logging stream + closed stderr must not raise
    closed_stream = io.StringIO()
    closed_stream.close()
    handler = logging.StreamHandler(closed_stream)
    boundary_mod.log.addHandler(handler)
    try:
        with patch("sys.stderr", closed_stream):
            _safe_agent_log("Closed stream message", level="warning")
        with patch("sys.stderr", None), \
             patch.object(boundary_mod.log, "warning", side_effect=BrokenPipeError("closed")):
            _safe_agent_log("No stderr message", level="warning")
    finally:
        boundary_mod.log.removeHandler(handler)


def test_never_crash_pipeline_passes_through_successful_return():
    @never_crash_pipeline()
    def add(a, b):
        """Docstring."""
        return a + b
    assert add(2, 3) == 5
    assert add.__name__ == "add"
    assert add.__doc__ == "Docstring."


def test_listener_and_client_use_safe_agent_log_instead_of_log_debug(monkeypatch):
    import inspect
    from types import SimpleNamespace
    import dagtab_agent.listener as listener_mod
    import dagtab_agent.client as client_mod

    # Zero direct log.debug( calls in listener._handle_task_completion and client send helpers
    listener_src = inspect.getsource(listener_mod._handle_task_completion)
    assert "log.debug(" not in listener_src
    assert "_safe_agent_log(" in listener_src

    client_send_src = inspect.getsource(client_mod.send_event) + inspect.getsource(client_mod.send_events_batch)
    assert "log.debug(" not in client_send_src
    assert "_safe_agent_log(" in client_send_src

    # Runtime verification: _handle_task_completion routes debug messages via _safe_agent_log(..., level="debug")
    logged = []
    monkeypatch.setattr(
        listener_mod,
        "_safe_agent_log",
        lambda msg, level="warning": logged.append((msg, level)),
    )
    monkeypatch.setattr(listener_mod, "extract_job_metadata", lambda ti, **kw: None)
    listener_mod._handle_task_completion(SimpleNamespace(dag_id="d", task_id="t"))
    assert len(logged) >= 2
    assert all(level == "debug" for _, level in logged)


