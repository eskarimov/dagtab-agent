from __future__ import annotations

import json
import logging
import os
import threading
from typing import Callable, Dict, List, Optional, Tuple

log = logging.getLogger(__name__)

_METADATA_TIMEOUT_SECONDS = 0.3
_MAX_CREDENTIAL_FILE_BYTES = 65536
_GCE_METADATA_LOCK = threading.Lock()
_GCE_METADATA_CACHE: Dict[str, Optional[str]] = {}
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
) -> Tuple[bool, Optional[str]]:
    """Run a potentially blocking probe in a bounded daemon thread, returning (probe_ran, value)."""
    if not semaphore.acquire(blocking=False):
        return False, None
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
        return False, None
    thread.join(timeout=timeout)
    return True, (result_box[0] if result_box else None)


def _probe_gce_metadata_email() -> Optional[str]:
    """Probe the GCE metadata server once per host per process, caching both hits and misses."""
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

    probe_ran, email = _run_bounded_probe(
        _fetch_metadata_email,
        timeout=_METADATA_TIMEOUT_SECONDS,
        semaphore=_METADATA_THREAD_SEMAPHORE,
    )
    if probe_ran:
        with _GCE_METADATA_LOCK:
            _GCE_METADATA_CACHE[metadata_host] = email
    return email


def _valid_email(val: object) -> Optional[str]:
    if isinstance(val, str) and not type(val).__name__.endswith("Mock"):
        cand = val.strip()
        if "@" in cand and cand.lower() != "default":
            return cand
    return None


def _extract_from_impersonation_chain(impersonation: object) -> Optional[str]:
    if not impersonation or type(impersonation).__name__.endswith("Mock"):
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

        hook = None
        got_connection_extra_dict = False
        try:
            from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
            hook = GoogleBaseHook(gcp_conn_id=conn_id)
            conn = hook.get_connection(conn_id)
            extra_dejson = getattr(conn, "extra_dejson", None)
            if isinstance(extra_dejson, dict):
                got_connection_extra_dict = True
                email = _extract_from_extra_dejson(extra_dejson)
                if email:
                    return email
        except Exception:
            pass

        if hook is None:
            try:
                from airflow.hooks.base import BaseHook
                conn = BaseHook.get_connection(conn_id)
                extra_dejson = getattr(conn, "extra_dejson", None)
                if isinstance(extra_dejson, dict):
                    got_connection_extra_dict = True
                    email = _extract_from_extra_dejson(extra_dejson)
                    if email:
                        return email
            except Exception:
                pass

        email = _extract_client_email_from_json_file(os.getenv("GOOGLE_APPLICATION_CREDENTIALS"))
        if email:
            return email

        email = _probe_gce_metadata_email()
        if email:
            return email

        if hook is not None and not got_connection_extra_dict and callable(getattr(hook, "get_credentials", None)):
            def _fetch_hook_creds() -> Optional[str]:
                creds = hook.get_credentials()
                return _valid_email(getattr(creds, "service_account_email", None))

            _, email = _run_bounded_probe(
                _fetch_hook_creds,
                timeout=_METADATA_TIMEOUT_SECONDS,
                semaphore=_CREDENTIAL_THREAD_SEMAPHORE,
            )
            if email:
                return email
    except Exception as e:
        log.debug(f"Failed to resolve execution principal: {e}")
    return None
