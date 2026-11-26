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

