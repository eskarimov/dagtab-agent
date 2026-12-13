from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple

from dagtab_agent.boundary import _safe_agent_log

_EMAIL_RE = re.compile(r"[^@\s:]+@[^@\s:]+\.[^@\s:]+")

_METADATA_TIMEOUT_SECONDS = 0.3
_MAX_CREDENTIAL_FILE_BYTES = 65536
_GCE_METADATA_LOCK = threading.Lock()
_GCE_METADATA_CACHE: Dict[str, Optional[str]] = {}
_CONNECTION_THREAD_SEMAPHORE = threading.BoundedSemaphore(4)
_CREDENTIAL_THREAD_SEMAPHORE = threading.BoundedSemaphore(4)
_METADATA_THREAD_SEMAPHORE = threading.BoundedSemaphore(4)


def _reset_principal_cache() -> None:
    """Clear the process-level GCE metadata probe cache (intended for tests)."""
    with _GCE_METADATA_LOCK:
        _GCE_METADATA_CACHE.clear()


def _run_bounded_probe(
    fn: Callable[[], Optional[str]],
    *,
    timeout: float,
    semaphore: threading.BoundedSemaphore,
) -> Tuple[bool, bool, Optional[str]]:
    """Run a potentially blocking probe in a bounded daemon thread, returning (probe_ran, timed_out, value)."""
    if timeout <= 0:
        return False, False, None
    if not semaphore.acquire(blocking=False):
        return False, False, None
    result_box: List[Optional[str]] = []

    def _runner() -> None:
        try:
            result_box.append(fn())
        except Exception:
            pass
        finally:
            semaphore.release()

    try:
        thread = threading.Thread(target=_runner, daemon=True)
        thread.start()
    except Exception:
        semaphore.release()
        return False, False, None
    thread.join(timeout=timeout)
    timed_out = thread.is_alive()
    return True, timed_out, (result_box[0] if result_box else None)


def _probe_gce_metadata_email(timeout: Optional[float] = None) -> Optional[str]:
    """Probe the GCE metadata server once per host per process, caching hits and completed misses (never timeouts)."""
    effective_timeout = _METADATA_TIMEOUT_SECONDS if timeout is None else timeout
    if effective_timeout <= 0:
        return None
    metadata_host = os.getenv("GCE_METADATA_HOST", "metadata.google.internal").strip() or "metadata.google.internal"
    with _GCE_METADATA_LOCK:
        if metadata_host in _GCE_METADATA_CACHE:
            return _GCE_METADATA_CACHE[metadata_host]

    def _fetch_metadata_email() -> Optional[str]:
        import requests

        resp = requests.get(
            f"http://{metadata_host}/computeMetadata/v1/instance/service-accounts/default/email",
            headers={"Metadata-Flavor": "Google"},
            timeout=_METADATA_TIMEOUT_SECONDS,
            allow_redirects=False,
        )
        if getattr(resp, "status_code", None) == 200:
            return _valid_email(getattr(resp, "text", None))
        return None

    probe_ran, timed_out, email = _run_bounded_probe(
        _fetch_metadata_email,
        timeout=effective_timeout,
        semaphore=_METADATA_THREAD_SEMAPHORE,
    )
    if probe_ran and not timed_out:
        with _GCE_METADATA_LOCK:
            _GCE_METADATA_CACHE[metadata_host] = email
    return email


def _valid_email(val: object) -> Optional[str]:
    if isinstance(val, str):
        cand = val.strip()
        if cand.lower() != "default" and _EMAIL_RE.fullmatch(cand):
            return cand
    return None


def _extract_from_impersonation_chain(impersonation: object) -> Optional[str]:
    if not impersonation:
        return None
    if isinstance(impersonation, (list, tuple)):
        return _valid_email(str(impersonation[-1]))
    if isinstance(impersonation, str):
        parts = [p.strip() for p in impersonation.split(",") if p.strip()]
        return _valid_email(parts[-1] if parts else impersonation)
    return None


def _extract_client_email_from_json_file(path: object) -> Optional[str]:
    if not isinstance(path, str):
        return None
    clean_path = path.strip()
    if not clean_path or not os.path.isfile(clean_path):
        return None
    try:
        with open(clean_path, "r", encoding="utf-8") as fh:
            raw = fh.read(_MAX_CREDENTIAL_FILE_BYTES)
        data = json.loads(raw)
        if isinstance(data, dict):
            return _valid_email(data.get("client_email"))
    except Exception:
        pass
    return None


def _extract_from_extra_dejson(extra_dejson: object) -> Optional[str]:
    if not isinstance(extra_dejson, dict):
        return None
    for key in ("impersonation_chain", "extra__google_cloud_platform__impersonation_chain"):
        email = _extract_from_impersonation_chain(extra_dejson.get(key))
        if email:
            return email
    for key in ("keyfile_dict", "extra__google_cloud_platform__keyfile_dict"):
        kf = extra_dejson.get(key)
        if isinstance(kf, str) and kf.strip():
            try:
                kf = json.loads(kf)
            except Exception:
                kf = None
        if isinstance(kf, dict):
            email = _valid_email(kf.get("client_email"))
            if email:
                return email
    for key in ("key_path", "extra__google_cloud_platform__key_path"):
        email = _extract_client_email_from_json_file(extra_dejson.get(key))
        if email:
            return email
    return None


def _resolve_principal(task: object) -> Optional[str]:
    """Resolves the GCP service account executing the task without unbounded network calls."""
    try:
        if task is None:
            return None

        email = _extract_from_impersonation_chain(getattr(task, "impersonation_chain", None))
        if email:
            return email

        direct_sa = getattr(task, "service_account_email", None) or getattr(task, "principal_email", None)
        email = _valid_email(direct_sa)
        if email:
            return email

        conn_id = getattr(task, "gcp_conn_id", None) or getattr(task, "conn_id", None)
        if conn_id is None or not isinstance(conn_id, str) or not conn_id.strip():
            conn_id = "google_cloud_default"
        else:
            conn_id = conn_id.strip()

        deadline = time.monotonic() + _METADATA_TIMEOUT_SECONDS
        hook = None
        if "airflow.sdk" not in sys.modules:
            try:
                from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
                hook = GoogleBaseHook(gcp_conn_id=conn_id)
                remaining = max(0.0, deadline - time.monotonic())
                if remaining > 0:
                    def _fetch_google_conn() -> Optional[str]:
                        conn = hook.get_connection(conn_id)
                        return _extract_from_extra_dejson(getattr(conn, "extra_dejson", None))

                    _, timed_out, email = _run_bounded_probe(
                        _fetch_google_conn,
                        timeout=remaining,
                        semaphore=_CONNECTION_THREAD_SEMAPHORE,
                    )
                    if email:
                        return email
                    if timed_out:
                        return None
            except Exception:
                pass

            if hook is None:
                try:
                    from airflow.hooks.base import BaseHook
                    remaining = max(0.0, deadline - time.monotonic())
                    if remaining > 0:
                        def _fetch_base_conn() -> Optional[str]:
                            conn = BaseHook.get_connection(conn_id)
                            return _extract_from_extra_dejson(getattr(conn, "extra_dejson", None))

                        _, timed_out, email = _run_bounded_probe(
                            _fetch_base_conn,
                            timeout=remaining,
                            semaphore=_CONNECTION_THREAD_SEMAPHORE,
                        )
                        if email:
                            return email
                        if timed_out:
                            return None
                except Exception:
                    pass

        email = _extract_client_email_from_json_file(os.getenv("GOOGLE_APPLICATION_CREDENTIALS"))
        if email:
            return email

        remaining = max(0.0, deadline - time.monotonic())
        if remaining > 0:
            email = _probe_gce_metadata_email(timeout=remaining)
            if email:
                return email

        if hook is not None and callable(getattr(hook, "get_credentials", None)):
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                def _fetch_hook_creds() -> Optional[str]:
                    creds = hook.get_credentials()
                    return _valid_email(getattr(creds, "service_account_email", None))

                _, _, email = _run_bounded_probe(
                    _fetch_hook_creds,
                    timeout=remaining,
                    semaphore=_CREDENTIAL_THREAD_SEMAPHORE,
                )
                if email:
                    return email
    except Exception as e:
        _safe_agent_log(f"Failed to resolve execution principal: {e}", level="debug")
    return None
