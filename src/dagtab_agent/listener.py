from __future__ import annotations
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional
try:
    from airflow.listeners import hookimpl
except ImportError:
    def hookimpl(func):
        return func
from dagtab_agent.extractors import (
    _resolve_qualified_job_id,
    _split_qualified_job_id,
    extract_job_metadata,
)
from dagtab_agent.client import (
    DEFAULT_JOIN_TIMEOUT,
    send_event,
    send_events_batch,
)
from dagtab_agent.boundary import _safe_agent_log, never_crash_pipeline

log = logging.getLogger(__name__)

_META_MAX_LENGTHS = (
    ("project_id", 128),
    ("location", 64),
    ("principal_email", 320),
    ("dbt_model", 256),
    ("task_start", 64),
    ("task_end", 64),
)


def _clamp_str(val: object, max_len: int) -> Optional[str]:
    if not isinstance(val, str):
        return None
    stripped = val.strip()
    if not stripped:
        return None
    return stripped[:max_len]


def _sanitize_cloud_metadata(metadata: Dict[str, Any]) -> Dict[str, Any]:
    clean_meta = dict(metadata)
    for field_name, max_len in _META_MAX_LENGTHS:
        if field_name in clean_meta and isinstance(clean_meta[field_name], str):
            clamped = _clamp_str(clean_meta[field_name], max_len)
            if clamped is None:
                clean_meta.pop(field_name, None)
            else:
                clean_meta[field_name] = clamped
    return clean_meta


@never_crash_pipeline(default_return=None)
def _handle_task_completion(
    ti: object = None,
    hook_name: str = "task_completion",
) -> None:
    if ti is None:
        return
    _safe_agent_log(f"Cost Agent: {hook_name} called for {getattr(ti, 'task_id', None)}", level="debug")
    metadata = extract_job_metadata(ti, is_failed=(hook_name == "on_task_instance_failed"))
    _safe_agent_log(f"Cost Agent: extracted metadata: {metadata}", level="debug")
    if not metadata:
        return

    dag_id = _clamp_str(getattr(ti, "dag_id", None), 256)
    if not dag_id:
        _safe_agent_log("Cost Agent: Skipping event with missing/empty dag_id", level="debug")
        return

    task_id = _clamp_str(getattr(ti, "task_id", None), 256)

    exec_dt = getattr(ti, "start_date", None) or datetime.now(timezone.utc)
    exec_str = exec_dt.isoformat() if hasattr(exec_dt, "isoformat") else str(exec_dt)
    clean_meta = _sanitize_cloud_metadata(metadata)

    payload: Dict[str, Any] = {
        "dag_id": dag_id,
        "task_id": task_id,
        "execution_date": exec_str[:64],
        "cloud_metadata": clean_meta,
    }
    map_idx = getattr(ti, "map_index", None)
    if isinstance(map_idx, int) and not isinstance(map_idx, bool) and map_idx >= 0:
        payload["map_index"] = map_idx
    run_id = _clamp_str(getattr(ti, "run_id", None), 256)
    if run_id:
        payload["run_id"] = run_id

    thread = None
    if clean_meta.get("job_ids"):
        job_ids = clean_meta["job_ids"]
        payloads = []
        for single_id in job_ids:
            single_meta = dict(clean_meta)
            single_meta.pop("job_ids", None)
            split_p, split_l, clean_id = _split_qualified_job_id(str(single_id))
            if split_p:
                single_meta["project_id"] = split_p[:128]
            if split_l:
                single_meta["location"] = split_l[:64]
            single_meta["job_id"] = (clean_id or str(single_id).strip())[:1024]
            single_payload = dict(payload)
            single_payload["cloud_metadata"] = single_meta
            payloads.append(single_payload)

        if len(payloads) > 1:
            _safe_agent_log(f"Cost Agent: Sending {len(payloads)} payloads via session batch", level="debug")
            thread = send_events_batch(payloads)
        elif len(payloads) == 1:
            _safe_agent_log(f"Cost Agent: Sending payload: {payloads[0]}", level="debug")
            thread = send_event(payloads[0])
    else:
        if isinstance(clean_meta.get("job_id"), str):
            resolved_p, resolved_l, clean_id = _resolve_qualified_job_id(
                clean_meta["job_id"],
                default_project=clean_meta.get("project_id"),
                default_location=clean_meta.get("location"),
            )
            if isinstance(resolved_p, str) and resolved_p:
                clean_meta["project_id"] = resolved_p[:128]
            if isinstance(resolved_l, str) and resolved_l:
                clean_meta["location"] = resolved_l[:64]
            if clean_id:
                clean_meta["job_id"] = clean_id[:1024]
        _safe_agent_log(f"Cost Agent: Sending payload: {payload}", level="debug")
        thread = send_event(payload)

    if thread is not None and hasattr(thread, "join"):
        thread.join(timeout=DEFAULT_JOIN_TIMEOUT)


class DagTabAgentListener:
    def _handle_task_completion(
        self,
        task_instance: object = None,
        hook_name: str = "task_completion",
    ) -> None:
        _handle_task_completion(task_instance, hook_name=hook_name)

    @hookimpl
    def on_task_instance_success(self, previous_state=None, task_instance=None, **kwargs):
        self._handle_task_completion(task_instance, "on_task_instance_success")

    @hookimpl
    def on_task_instance_failed(self, previous_state=None, task_instance=None, **kwargs):
        self._handle_task_completion(task_instance, "on_task_instance_failed")


CostAgentListener = DagTabAgentListener
