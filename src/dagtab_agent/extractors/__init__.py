from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

from .identifiers import (
    DBT_OPERATOR_KEYWORDS,
    _BQ_DBT_HINTS,
    _BQ_HINT_KEYWORDS,
    _BQ_IDENTIFIER_RE,
    _BQ_JOB_ID_RE,
    _CAMEL_SPLIT_RE,
    _DBT_HINT_KEYWORDS,
    _DBT_IDENTIFIER_RE,
    _DEDICATED_SCAN_KEYWORDS,
    _GENERIC_OPERATOR_HINT_ATTRS,
    _KNOWN_JOB_PREFIXES,
    _MAX_FANOUT_JOB_IDS,
    NON_QUERY_BQ_OPERATORS,
    _QUALIFIED_JOB_ID_RE,
    _SCAN_CANDIDATE_KEYWORDS,
    _SCAN_SKIP_KEYWORDS,
    _UUID_RE,
    _clean_str,
    _is_valid_bq_job_id,
    _looks_like_job_id,
    _resolve_qualified_job_id,
    _safe_xcom_pull,
    _split_qualified_job_id,
)
from .principal import _resolve_principal
from .strategies.bigquery import _extract_bigquery_id
from .strategies.containers import (
    _classify_generic_hints,
    _has_bq_or_dbt_hint,
    _task_is_scan_candidate,
)
from .strategies.dbt import (
    extract_dbt_metadata,
    is_dbt_operator,
)
from ..boundary import never_crash_pipeline

log = logging.getLogger(__name__)


def _coerce_datetime(val: object) -> Optional[datetime]:
    if isinstance(val, datetime):
        return val if val.tzinfo is not None else val.replace(tzinfo=timezone.utc)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        except Exception:
            return None
    return None


def _pick_dbt_model(dbt_meta: Dict[str, Any]) -> Optional[str]:
    return (
        dbt_meta.get("dbt_model")
        or dbt_meta.get("model_name")
        or dbt_meta.get("models")
        or dbt_meta.get("select")
    )


@never_crash_pipeline(default_return=None)
def extract_job_metadata(
    task_instance: object,
    task: Optional[object] = None,
    is_failed: Optional[bool] = None,
) -> Optional[Dict[str, Any]]:
    """
    Inspects a TaskInstance to find the external Cloud Job ID.
    Works for both Airflow 2.x and 3.x.
    For non-BigQuery operators executing code (e.g., BashOperator running dbt),
    returns a scan request with the task's time window.
    """
    if task is None:
        task = getattr(task_instance, "task", None)
    operator_name = None
    if task is not None:
        op = getattr(task, "operator_name", None)
        if isinstance(op, str) and op:
            operator_name = op
    if not operator_name:
        for attr in ("operator", "operator_name"):
            op = getattr(task_instance, attr, None)
            if isinstance(op, str) and op:
                operator_name = op
                break
    if not operator_name and task is not None:
        cls_name = getattr(task.__class__, "__name__", "")
        if isinstance(cls_name, str) and cls_name:
            operator_name = cls_name

    if not isinstance(operator_name, str) or not operator_name:
        return None

    op_lower = operator_name.lower()
    task_cls_name = getattr(task.__class__, "__name__", "") if task is not None else ""
    is_taskflow = (
        "@task" in op_lower
        or "decoratedoperator" in op_lower
        or "decoratedoperator" in task_cls_name.lower()
    )

    if any(
        skip in op_lower
        and not (skip == "branch" and ("sql" in op_lower or "bigquery" in op_lower))
        for skip in _SCAN_SKIP_KEYWORDS
    ):
        return None

    if any(non_q in op_lower for non_q in NON_QUERY_BQ_OPERATORS):
        return None

    is_bq_sql_operator = False
    if "sql" in op_lower and "cloudsql" not in op_lower and "postgres" not in op_lower and "mysql" not in op_lower:
        for obj in (task, task_instance):
            if obj is None:
                continue
            conn_id = getattr(obj, "conn_id", None) or getattr(obj, "gcp_conn_id", None)
            if isinstance(conn_id, str):
                c_lower = conn_id.lower()
                if (
                    c_lower == "google_cloud_default"
                    or any(k in c_lower for k in ("bigquery", "google_cloud_bigquery"))
                    or bool(_BQ_IDENTIFIER_RE.search(c_lower))
                ):
                    is_bq_sql_operator = True
                    break
            hook_params = getattr(obj, "hook_params", None)
            if isinstance(hook_params, dict):
                hp_str = " ".join(f"{k} {v}" for k, v in hook_params.items()).lower()
                if "bigquery" in hp_str or bool(_BQ_IDENTIFIER_RE.search(hp_str)):
                    is_bq_sql_operator = True
                    break
            elif isinstance(hook_params, str):
                if "bigquery" in hook_params.lower() or bool(_BQ_IDENTIFIER_RE.search(hook_params.lower())):
                    is_bq_sql_operator = True
                    break

    ti_task_id = getattr(task_instance, "task_id", None)
    tid_str = ti_task_id if isinstance(ti_task_id, str) else ""

    is_bq_operator = ("bigquery" in op_lower) or is_bq_sql_operator
    generic_hints: Optional[Tuple[bool, bool]] = None

    def _get_generic_hints() -> Tuple[bool, bool]:
        nonlocal generic_hints
        if generic_hints is None:
            generic_hints = _classify_generic_hints(task, op_lower, task_id=tid_str)
        return generic_hints

    def _get_generic_hint() -> bool:
        return any(_get_generic_hints())

    taskflow_has_hint = is_taskflow and _get_generic_hint()
    python_has_bq_hint = ("python" in op_lower) and _get_generic_hints()[0]
    tid_lower = tid_str.lower()
    has_dbt_hint = (
        is_dbt_operator(op_lower)
        or bool(_DBT_IDENTIFIER_RE.search(tid_lower))
        or "cosmos" in tid_lower
        or (not is_bq_operator and _get_generic_hint())
    )

    if is_bq_operator or taskflow_has_hint or python_has_bq_hint:
        bq_metadata = _extract_bigquery_id(task_instance, task=task)
        if bq_metadata:
            if has_dbt_hint and not bq_metadata.get("dbt_model"):
                dbt_meta = extract_dbt_metadata(task_instance, task)
                if dbt_meta:
                    dbt_model = _pick_dbt_model(dbt_meta)
                    if dbt_model:
                        bq_metadata["dbt_model"] = dbt_model
            return bq_metadata
        # No job id in XCom (do_xcom_push=False, non-deferrable check operators, ...):
        # fall through to the task-window scan so jobs can still be attributed.

    if not is_bq_operator:
        # Check if this operator is a candidate for external query execution
        if not (is_dbt_operator(op_lower) or any(cand in op_lower for cand in _SCAN_CANDIDATE_KEYWORDS) or is_taskflow):
            return None

        # Dedicated dbt/Cosmos operators always scan; generic/TaskFlow operators need a BQ/dbt hint
        if not is_dbt_operator(op_lower):
            if is_taskflow:
                if not taskflow_has_hint:
                    return None
            elif not _get_generic_hint():
                return None

    # Fallback: report the task window for INFORMATION_SCHEMA scanning.
    # This enables cost attribution for dbt-core, raw SQL scripts,
    # or any operator that triggers BigQuery work indirectly.
    try:
        task_start = getattr(task_instance, "start_date", None) or getattr(getattr(task_instance, "ti", None), "start_date", None)
        if not isinstance(task_start, (datetime, str)):
            task_start = datetime.now(timezone.utc) - timedelta(minutes=5)

        task_end = getattr(task_instance, "end_date", None)
        if not isinstance(task_end, (datetime, str)):
            task_end = datetime.now(timezone.utc)

        parsed_start = _coerce_datetime(task_start)
        parsed_end = _coerce_datetime(task_end)
        if parsed_start is not None and parsed_end is not None:
            if parsed_end < parsed_start:
                task_end = task_start if isinstance(task_start, datetime) else parsed_start
                parsed_end = parsed_start
            elif parsed_end - parsed_start > timedelta(hours=24):
                task_start = parsed_end - timedelta(hours=24)
                parsed_start = task_start

        scan_project_id = None
        scan_location = None
        if is_bq_operator or is_taskflow:
            cfg = getattr(task, "configuration", None) or {}
            raw_ref = cfg.get("jobReference") if isinstance(cfg, dict) else None
            job_ref = raw_ref if isinstance(raw_ref, dict) else {}
            scan_project_id = _clean_str(getattr(task, "project_id", None)) or _clean_str(job_ref.get("projectId"))
            scan_location = (
                _clean_str(getattr(task, "location", None))
                or _clean_str(job_ref.get("location"))
                or _clean_str(getattr(task, "region", None))
            )

        dbt_meta = None
        if has_dbt_hint:
            dbt_meta = extract_dbt_metadata(task_instance, task)
            if dbt_meta:
                if not scan_project_id and dbt_meta.get("project_id"):
                    scan_project_id = dbt_meta["project_id"]
                if not scan_location and dbt_meta.get("location"):
                    scan_location = dbt_meta["location"]

        result: Dict[str, Any] = {
            "provider": "gcp_bigquery_scan",
            "scan_mode": True,
            "project_id": scan_project_id,
            "task_start": task_start.isoformat() if hasattr(task_start, "isoformat") else str(task_start),
            "task_end": task_end.isoformat() if hasattr(task_end, "isoformat") else (str(task_end) if task_end else None),
        }
        if scan_location:
            result["location"] = scan_location

        if dbt_meta:
            dbt_model = _pick_dbt_model(dbt_meta)
            if dbt_model:
                result["dbt_model"] = dbt_model
            if dbt_meta.get("job_id"):
                result["job_id"] = dbt_meta["job_id"]
                result["provider"] = "gcp_bigquery"
                result.pop("scan_mode", None)
            if dbt_meta.get("job_ids"):
                result["job_ids"] = dbt_meta["job_ids"]
                result["provider"] = "gcp_bigquery"
                result.pop("scan_mode", None)

        if is_failed is None:
            state = getattr(task_instance, "state", None)
            task_failed = isinstance(state, str) and state.lower() in ("failed", "upstream_failed")
        else:
            task_failed = bool(is_failed)

        if result.get("provider") == "gcp_bigquery":
            result.pop("allow_unlabeled", None)
        else:
            if is_bq_operator:
                # allow_unlabeled is only set if the task is explicitly a BigQuery execution operator
                # that did not fail before query execution, or has a verified query execution context.
                is_exec = is_bq_sql_operator or any(k in op_lower for k in ("insertjob", "execute", "query", "check"))
                if not is_exec and task is not None:
                    cfg = getattr(task, "configuration", None)
                    if isinstance(cfg, dict) and ("query" in cfg or "jobReference" in cfg):
                        is_exec = True
                    elif getattr(task, "sql", None):
                        is_exec = True

                if is_exec:
                    if not task_failed:
                        result["allow_unlabeled"] = True
                    else:
                        # Only allow unlabeled for a failed task if it had a verified query execution context
                        # and ran for a non-zero time window (did not fail before query execution)
                        has_ctx = False
                        if task is not None:
                            cfg = getattr(task, "configuration", None)
                            if isinstance(cfg, dict) and ("query" in cfg or "jobReference" in cfg):
                                has_ctx = True
                            elif getattr(task, "sql", None):
                                has_ctx = True
                        ran = False
                        raw_start = getattr(task_instance, "start_date", None)
                        if (
                            isinstance(raw_start, (datetime, str))
                            and parsed_start is not None
                            and parsed_end is not None
                        ):
                            try:
                                ran = (parsed_end - parsed_start).total_seconds() > 0
                            except Exception:
                                ran = False
                        if has_ctx and ran:
                            result["allow_unlabeled"] = True

            elif is_taskflow:
                if not task_failed:
                    result["allow_unlabeled"] = True
            elif (
                not task_failed
                and not is_dbt_operator(op_lower)
                and any(k in op_lower for k in ("python", "bash", "k8s", "kubernetes", "docker", "gke"))
            ):
                has_generic_bq_hint, has_generic_dbt_hint = _get_generic_hints()
                if has_generic_bq_hint and not has_generic_dbt_hint:
                    result["allow_unlabeled"] = True

            if result.get("allow_unlabeled") and task is not None:
                principal = _resolve_principal(task)
                if principal:
                    result["principal_email"] = principal

        return result

    except Exception as e:
        log.debug(f"Could not extract scan metadata for {getattr(task_instance, 'task_id', None)}: {e}")
        return None


extract_cloud_metadata = extract_job_metadata

__all__ = [
    "extract_job_metadata",
    "extract_cloud_metadata",
    "_clean_str",
    "_is_valid_bq_job_id",
    "_looks_like_job_id",
    "_resolve_qualified_job_id",
    "_split_qualified_job_id",
    "_extract_bigquery_id",
    "_resolve_principal",
    "_classify_generic_hints",
    "_has_bq_or_dbt_hint",
    "_task_is_scan_candidate",
    "_MAX_FANOUT_JOB_IDS",
    "NON_QUERY_BQ_OPERATORS",
    "_BQ_IDENTIFIER_RE",
    "_BQ_JOB_ID_RE",
    "_KNOWN_JOB_PREFIXES",
    "_UUID_RE",
    "_QUALIFIED_JOB_ID_RE",
    "_SCAN_SKIP_KEYWORDS",
    "_SCAN_CANDIDATE_KEYWORDS",
    "_DEDICATED_SCAN_KEYWORDS",
    "_GENERIC_OPERATOR_HINT_ATTRS",
    "_BQ_DBT_HINTS",
    "_BQ_HINT_KEYWORDS",
    "_DBT_HINT_KEYWORDS",
    "is_dbt_operator",
    "extract_dbt_metadata",
    "DBT_OPERATOR_KEYWORDS",
]
