from __future__ import annotations
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional
try:
    from airflow.listeners import hookimpl
except ImportError:
    def hookimpl(func):
        return func
from dagtab_agent.extractors import _split_qualified_job_id, extract_job_metadata
from dagtab_agent.client import (
    DEFAULT_JOIN_TIMEOUT,
    send_event,
    send_events_batch,
)
from dagtab_agent.boundary import never_crash_pipeline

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
            clean_meta[field_name] = clean_meta[field_name][:max_len]
    return clean_meta


@never_crash_pipeline(default_return=None)
def _handle_task_completion(*args, **kwargs):
    hook_name = "task_completion"
    ti = None
    cleaned_args = list(args)
    if cleaned_args and isinstance(cleaned_args[0], DagTabAgentListener):
        cleaned_args.pop(0)

    if cleaned_args:
        ti = cleaned_args[0]
        for extra in cleaned_args[1:]:
            if isinstance(extra, str):
                hook_name = extra
    if "hook_name" in kwargs:
        hook_name = kwargs["hook_name"]
    if "task_instance" in kwargs:
        ti = kwargs["task_instance"]

    if ti is None:
        return
    log.debug(f"Cost Agent: {hook_name} called for {getattr(ti, 'task_id', None)}")
    metadata = extract_job_metadata(ti, is_failed=(hook_name == "on_task_instance_failed"))
    log.debug(f"Cost Agent: extracted metadata: {metadata}")
    if not metadata:
        return

    dag_id = _clamp_str(getattr(ti, "dag_id", None), 256)
    if not dag_id:
        log.debug("Cost Agent: Skipping event with missing/empty dag_id")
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
            single_meta["job_id"] = (clean_id or str(single_id).strip())[:1153]
            single_payload = dict(payload)
            single_payload["cloud_metadata"] = single_meta
            payloads.append(single_payload)

        if len(payloads) > 1:
            log.debug(f"Cost Agent: Sending {len(payloads)} payloads via session batch")
            thread = send_events_batch(payloads)
        elif len(payloads) == 1:
            log.debug(f"Cost Agent: Sending payload: {payloads[0]}")
            thread = send_event(payloads[0])
    else:
        if isinstance(clean_meta.get("job_id"), str):
            split_p, split_l, clean_id = _split_qualified_job_id(clean_meta["job_id"])
            if split_p and not clean_meta.get("project_id"):
                clean_meta["project_id"] = split_p[:128]
            if split_l and not clean_meta.get("location"):
                clean_meta["location"] = split_l[:64]
            if split_p or split_l:
                clean_meta["job_id"] = clean_id[:1153]
        log.debug(f"Cost Agent: Sending payload: {payload}")
        thread = send_event(payload)

    if thread is not None and hasattr(thread, "join"):
        thread.join(timeout=DEFAULT_JOIN_TIMEOUT)


class DagTabAgentListener:
    @hookimpl
    def on_task_instance_running(self, previous_state=None, task_instance=None, **kwargs):
        """Hook called when task instance transitions to running.
        Context variables (AIRFLOW_CTX_DAG_ID, AIRFLOW_CTX_TASK_ID) are managed
        natively per-task by Airflow without mutating global process state.
        """
        pass

    @never_crash_pipeline(default_return=None)
    def _handle_task_completion(self, task_instance=None, hook_name: str = "task_completion"):
        _handle_task_completion(task_instance, hook_name=hook_name)

    @hookimpl
    def on_task_instance_success(self, previous_state=None, task_instance=None, **kwargs):
        self._handle_task_completion(task_instance, "on_task_instance_success")

    @hookimpl
    def on_task_instance_failed(self, previous_state=None, task_instance=None, **kwargs):
        self._handle_task_completion(task_instance, "on_task_instance_failed")


CostAgentListener = DagTabAgentListener
