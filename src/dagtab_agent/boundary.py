from __future__ import annotations
import functools
import logging
import sys
from typing import Any, Callable

log = logging.getLogger("airflow.plugins.dagtab_agent")
_VALID_LOG_LEVELS = ("debug", "info", "warning", "error", "critical")


def _safe_agent_log(message: str, level: str = "warning") -> None:
    """Safely log a message to logger or stderr, handling closed handles gracefully."""
    try:
        formatted = f"[DagTab] {message}"
    except Exception:
        return
    try:
        # First try standard logging
        lvl = level.lower() if isinstance(level, str) and level.lower() in _VALID_LOG_LEVELS else "warning"
        log_method = getattr(log, lvl, log.warning)
        if callable(log_method):
            log_method(formatted)
        else:
            log.warning(formatted)
    except Exception:
        try:
            stderr = sys.stderr
            if stderr is not None and getattr(stderr, "closed", False) is not True:
                stderr.write(f"{formatted}\n")
        except Exception:
            pass


def never_crash_pipeline(default_return: Any = None) -> Callable:
    """Decorator ensuring that any unexpected exception in agent code never fails the Airflow task."""
    def decorator(func: Callable) -> Callable:
        def wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as exc:
                try:
                    fname = getattr(func, "__name__", repr(func))
                except Exception:
                    fname = "<unnamed callable>"
                _safe_agent_log(f"Error in {fname}: {exc}")
                return default_return
        try:
            functools.update_wrapper(wrapper, func)
        except Exception:
            pass
        return wrapper
    return decorator
