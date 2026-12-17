from __future__ import annotations
import hashlib
import json
import logging
import os
import re
import threading
import time
from typing import Any, Callable, Iterator, List, Optional, Tuple
import requests
from dagtab_agent.boundary import never_crash_pipeline, _safe_agent_log

log = logging.getLogger(__name__)

# DagTab SaaS Ingestion API URL
# Default points to the production API, can be overridden by DAGTAB_API_URL for local dev

DEFAULT_API_URL = "https://api.dagtab.com/api/v1/ingest"


def _get_config():
    """Resolve API key and URL from environment variables, then defaults.

    Priority (highest -> lowest):
      1. DAGTAB_* environment variables (DAGTAB_API_KEY, DAGTAB_API_URL, DAGTAB_BACKEND_URL)
      2. Built-in defaults (API URL only)
    """
    raw_key = os.getenv("DAGTAB_API_KEY")
    api_key = raw_key.strip() if isinstance(raw_key, str) and raw_key.strip() else None
    key_source = "env" if api_key else None

    raw_url = os.getenv("DAGTAB_API_URL")
    if not (isinstance(raw_url, str) and raw_url.strip()):
        backend_url = os.getenv("DAGTAB_BACKEND_URL")
        if isinstance(backend_url, str) and backend_url.strip():
            b_url = backend_url.strip().rstrip("/")
            raw_url = b_url if b_url.endswith("/api/v1/ingest") else f"{b_url}/api/v1/ingest"

    api_url = raw_url.strip() if isinstance(raw_url, str) and raw_url.strip() else None
    url_source = "env" if api_url else None

    # Default API URL
    if not api_url:
        api_url = DEFAULT_API_URL
        url_source = "default"

    return api_key, key_source, api_url, url_source


DEFAULT_REQUEST_TIMEOUT = (1.0, 1.2)  # 1.0s connect, 1.2s read = 2.2s max
DEFAULT_TOTAL_SEND_BUDGET = 2.0
DEFAULT_JOIN_TIMEOUT = 2.5

_MAX_BATCH_COUNT = 100
_MAX_BATCH_BYTES = 48_000
_BATCH_ENVELOPE_BYTES = len(b'{"events": []}')
_MAX_CONCURRENT_SEND_THREADS = 32
_SEND_SEMAPHORE = threading.BoundedSemaphore(_MAX_CONCURRENT_SEND_THREADS)

_CIRCUIT_FAILURE_THRESHOLD = 3
_CIRCUIT_COOLDOWN_SECONDS = 60.0
_CIRCUIT_LOCK = threading.Lock()
_consecutive_failures: int = 0
_circuit_open_until: float = 0.0


def _reset_circuit_breaker() -> None:
    global _consecutive_failures, _circuit_open_until
    with _CIRCUIT_LOCK:
        _consecutive_failures = 0
        _circuit_open_until = 0.0


def _is_circuit_open() -> bool:
    with _CIRCUIT_LOCK:
        return time.monotonic() < _circuit_open_until


def _record_send_success() -> None:
    global _consecutive_failures, _circuit_open_until
    with _CIRCUIT_LOCK:
        _consecutive_failures = 0
        _circuit_open_until = 0.0


def _record_send_failure() -> None:
    global _consecutive_failures, _circuit_open_until
    opened = False
    with _CIRCUIT_LOCK:
        _consecutive_failures += 1
        if _consecutive_failures >= _CIRCUIT_FAILURE_THRESHOLD:
            now = time.monotonic()
            opened = now >= _circuit_open_until
            _circuit_open_until = now + _CIRCUIT_COOLDOWN_SECONDS
    if opened:
        _safe_agent_log(
            f"DagTab API unreachable ({_CIRCUIT_FAILURE_THRESHOLD} consecutive failures); "
            f"pausing telemetry for {int(_CIRCUIT_COOLDOWN_SECONDS)}s to avoid delaying tasks."
        )


def _extract_redirect_location(resp: Any) -> str:
    resp_headers = getattr(resp, "headers", None)
    if resp_headers is not None and callable(getattr(resp_headers, "get", None)):
        raw_loc = resp_headers.get("Location") or resp_headers.get("location") or ""
        if isinstance(raw_loc, str):
            return raw_loc
    return ""


def _get_batch_api_url(api_url: str) -> str:
    stripped = api_url.strip().rstrip("/")
    if stripped.endswith("/batch"):
        return stripped
    return f"{stripped}/batch"


def _get_single_api_url(api_url: str) -> str:
    stripped = api_url.strip().rstrip("/")
    if stripped.endswith("/batch"):
        return stripped[:-len("/batch")]
    return stripped


def _compute_timeout(budget: float) -> Tuple[float, float]:
    connect_timeout = min(DEFAULT_REQUEST_TIMEOUT[0], max(0.01, budget * 0.45))
    read_timeout = min(DEFAULT_REQUEST_TIMEOUT[1], max(0.01, budget - connect_timeout))
    return (connect_timeout, read_timeout)


def _iter_batch_chunks(payloads: List[Any]) -> Iterator[Tuple[int, List[Any]]]:
    chunk: List[Any] = []
    chunk_bytes = _BATCH_ENVELOPE_BYTES
    start_idx = 0
    for idx, payload in enumerate(payloads):
        item_bytes = len(json.dumps(payload, default=str).encode("utf-8"))
        sep_bytes = 2 if chunk else 0
        if chunk and (
            len(chunk) >= _MAX_BATCH_COUNT
            or chunk_bytes + sep_bytes + item_bytes > _MAX_BATCH_BYTES
        ):
            yield start_idx, chunk
            chunk = [payload]
            chunk_bytes = _BATCH_ENVELOPE_BYTES + item_bytes
            start_idx = idx
        else:
            chunk.append(payload)
            chunk_bytes += sep_bytes + item_bytes
    if chunk:
        yield start_idx, chunk


def _post_json_safe(post_fn, url: str, body: Any, headers: dict, timeout: Tuple[float, float], fallback_statuses: Tuple[int, ...] = ()):
    try:
        encoded_body = json.dumps(body, default=str).encode("utf-8")
        req_headers = dict(headers) if headers is not None else {}
        if not any(k.lower() == "content-type" for k in req_headers):
            req_headers["Content-Type"] = "application/json"
        resp = post_fn(url, data=encoded_body, headers=req_headers, timeout=timeout, allow_redirects=False)
        if resp.status_code in fallback_statuses:
            _record_send_success()
            return resp
        if 300 <= resp.status_code < 400:
            location = _extract_redirect_location(resp)
            loc_suffix = f" -> {location}" if location else ""
            _safe_agent_log(f"POST {url} received unexpected redirect HTTP {resp.status_code}{loc_suffix}")
            _record_send_success()
        elif resp.status_code >= 500:
            _safe_agent_log(f"POST {url} returned HTTP {resp.status_code}: {resp.text[:200]}")
            _record_send_failure()
        elif resp.status_code >= 400:
            _safe_agent_log(f"POST {url} returned HTTP {resp.status_code}: {resp.text[:200]}")
            _record_send_success()
        else:
            _record_send_success()
        return resp
    except requests.exceptions.ConnectionError:
        _safe_agent_log(f"Connection failed: could not reach {url}")
        _record_send_failure()
    except requests.exceptions.Timeout:
        _safe_agent_log(f"Request to {url} timed out after {timeout}s")
        _record_send_failure()
    except Exception as e:
        _safe_agent_log(f"Unexpected error sending event: {e}")
        _record_send_failure()
    return None


def _send_async(payload, api_key, api_url, session=None):
    clean_key = api_key.strip() if isinstance(api_key, str) else api_key
    headers = {"Authorization": f"Bearer {clean_key}", "Content-Type": "application/json"}
    client = session or requests
    single_url = _get_single_api_url(api_url)
    _post_json_safe(client.post, single_url, payload, headers, DEFAULT_REQUEST_TIMEOUT)


def _send_batch_async(payloads, api_key, api_url, session=None, deadline=None):
    if not payloads:
        return

    clean_key = api_key.strip() if isinstance(api_key, str) else api_key
    headers = {"Authorization": f"Bearer {clean_key}", "Content-Type": "application/json"}
    single_url = _get_single_api_url(api_url)
    sess = None
    try:
        sess = session or requests.Session()
        if len(payloads) == 1:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0.1:
                    return
                req_timeout = _compute_timeout(remaining)
            else:
                req_timeout = DEFAULT_REQUEST_TIMEOUT

            _post_json_safe(sess.post, single_url, payloads[0], headers, req_timeout)
            return

        batch_url = _get_batch_api_url(api_url)
        fallback_start_idx = None

        for start_idx, chunk in _iter_batch_chunks(payloads):
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0.1:
                    break
                budget = min(DEFAULT_TOTAL_SEND_BUDGET, remaining)
            else:
                budget = DEFAULT_TOTAL_SEND_BUDGET

            req_timeout = _compute_timeout(budget)
            resp = _post_json_safe(
                sess.post,
                batch_url,
                {"events": chunk},
                headers,
                req_timeout,
                fallback_statuses=(404, 405),
            )
            if resp is not None and resp.status_code in (404, 405):
                fallback_start_idx = start_idx
                break

        if fallback_start_idx is not None:
            for payload in payloads[fallback_start_idx:]:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.1:
                        break
                    seq_timeout = _compute_timeout(remaining)
                else:
                    seq_timeout = DEFAULT_REQUEST_TIMEOUT

                _post_json_safe(sess.post, single_url, payload, headers, seq_timeout)
    except Exception as e:
        _safe_agent_log(f"Unexpected error sending batch: {e}")
    finally:
        if session is None and sess is not None:
            try:
                sess.close()
            except Exception:
                pass


def _spawn_send_thread(
    target: Callable[..., Any],
    args: Tuple[Any, ...],
    label: str = "event",
) -> Optional[threading.Thread]:
    if not _SEND_SEMAPHORE.acquire(blocking=False):
        _safe_agent_log(
            f"Concurrent send thread limit reached ({_MAX_CONCURRENT_SEND_THREADS}); dropping {label}"
        )
        return None

    def _worker() -> None:
        try:
            target(*args)
        finally:
            _SEND_SEMAPHORE.release()

    # Daemon thread ensures Airflow task execution / worker teardown is never blocked or delayed
    try:
        thread = threading.Thread(target=_worker, daemon=True)
        thread.start()
    except Exception:
        _SEND_SEMAPHORE.release()
        raise
    return thread


@never_crash_pipeline(default_return=None)
def send_event(payload, session=None):
    """Spawns a background thread to send data and returns the Thread object.

    Callers (such as CostAgentListener) join the returned thread with a bounded timeout
    (DEFAULT_JOIN_TIMEOUT) to guarantee delivery before worker process exit.
    """
    api_key, _, api_url, _ = _get_config()

    if not api_key:
        _safe_agent_log("DagTab Agent: Plugin disabled (no DAGTAB_API_KEY found)", level="debug")
        return None

    if _is_circuit_open():
        _safe_agent_log("DagTab Agent: Circuit breaker open; skipping event send", level="debug")
        return None

    return _spawn_send_thread(_send_async, (payload, api_key, api_url, session), label="event")


@never_crash_pipeline(default_return=None)
def send_events_batch(payloads, api_key=None, api_url=None, session=None):
    """Spawns a single background thread to send multiple events using HTTP keep-alive.
    Returns the Thread object so callers can join with a bounded timeout
    (DEFAULT_JOIN_TIMEOUT) to guarantee delivery before worker process exit.

    Args:
        payloads: list of event dictionaries to ingest.
        api_key: optional API key (resolved from environment if omitted).
        api_url: optional ingest URL (resolved from environment/default if omitted).
        session: optional requests.Session for connection reuse.
    """
    if not payloads:
        return None

    conf_key, _, conf_url, _ = _get_config()
    clean_key = api_key.strip() if isinstance(api_key, str) and api_key.strip() else None
    clean_url = api_url.strip() if isinstance(api_url, str) and api_url.strip() else None
    key = clean_key or conf_key
    url = clean_url or conf_url

    if not key:
        _safe_agent_log("DagTab Agent: Plugin disabled (no DAGTAB_API_KEY found)", level="debug")
        return None

    if _is_circuit_open():
        _safe_agent_log("DagTab Agent: Circuit breaker open; skipping batch send", level="debug")
        return None

    # Self-limiting execution deadline inside the background thread
    batch_timeout = min(10.0, max(DEFAULT_JOIN_TIMEOUT, 1.2 * len(payloads) + 0.5))
    deadline = time.monotonic() + batch_timeout

    return _spawn_send_thread(_send_batch_async, (payloads, key, url, session, deadline), label="batch")


def diagnose():
    """
    Run from `airflow shell` or any Python REPL to check agent configuration
    and connectivity without deploying a DAG.

    Usage:
        airflow shell
        >>> from dagtab_agent.client import diagnose
        >>> diagnose()
    """
    print("=" * 60)
    print("  DagTab Agent Diagnostics")
    print("=" * 60)

    # 1. Configuration
    api_key, key_source, api_url, url_source = _get_config()

    print(f"\n[Config]")
    if api_key:
        masked = api_key[:4] + "..." + api_key[-4:] if len(api_key) > 8 else "****"
        key_hash = hashlib.sha256(api_key.encode('utf-8')).hexdigest()
        print(f"  API Key:  {masked}  (source: {key_source})")
        print(f"  Key Hash: {key_hash[:16]}...  (compare with api_keys.key_hash in DB)")
    else:
        print("  API Key:  ❌ NOT SET")
        print("           Set via env var DAGTAB_API_KEY")

    print(f"  API URL:  {api_url}  (source: {url_source})")

    if not api_key:
        print("\n⛔ Cannot continue without an API key.")
        return

    # 2. Connectivity
    diagnose_url = re.sub(r"/ingest(?:/batch)?/?$", "/diagnose", api_url.strip())
    print(f"\n[Connectivity]")
    print(f"  Testing connection to {diagnose_url} ...")
    try:
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        resp = requests.get(diagnose_url, headers=headers, timeout=5, allow_redirects=False)

        print(f"  HTTP {resp.status_code}")
        if resp.status_code < 300:
            print("  ✅ Connection OK - API key is active and healthy")
        elif 300 <= resp.status_code < 400:
            location = _extract_redirect_location(resp)
            loc_suffix = f" -> {location}" if location else ""
            print(f"  ⚠️  Unexpected redirect (HTTP {resp.status_code}{loc_suffix}) — redirects are disabled to protect your API key; check DAGTAB_API_URL")
        elif resp.status_code == 401:
            print("  ❌ Authentication failed — invalid or revoked API key")
        elif resp.status_code == 403:
            print("  ❌ Access forbidden — check API key permissions")
        elif resp.status_code == 404:
            print(f"  ❌ Endpoint not found: {diagnose_url}")
        else:
            print(f"  ⚠️  Unexpected response: {resp.text[:200]}")
    except requests.exceptions.ConnectionError:
        print(f"  ❌ Connection failed — cannot reach {diagnose_url}")
    except requests.exceptions.Timeout:
        print(f"  ❌ Request timed out after 5s")
    except Exception as e:
        print(f"  ❌ Unexpected error: {e}")

    print("\n" + "=" * 60)
