from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple, Union

_BQ_IDENTIFIER_RE = re.compile(r"(?:^|[\W_])bq(?:$|[\W_])")
_DBT_IDENTIFIER_RE = re.compile(r"(?:^|[\W_])dbt(?:$|[\W_])")
_CAMEL_SPLIT_RE = re.compile(r"([a-z0-9])([A-Z])")
_BQ_JOB_ID_RE = re.compile(
    r"^(?:[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}:[a-zA-Z0-9_-]{1,64}\.)?[a-zA-Z0-9_-]{1,1024}$"
)
_MAX_FANOUT_JOB_IDS = 50
_MAX_FANOUT_ITEMS_INSPECTED = 500

_KNOWN_JOB_PREFIXES = (
    "airflow_",
    "job_",
    "bqjob_",
    "bquxjob_",
    "bqux_",
    "script_job_",
    "scheduled_query_",
    "dbt_",
)
_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
_QUALIFIED_JOB_ID_RE = re.compile(
    r"^([a-zA-Z0-9][a-zA-Z0-9._-]{0,62}):([a-zA-Z0-9_-]{1,64})\.([a-zA-Z0-9_-]{1,1024})$"
)

# Operator types likely to trigger external BigQuery or dbt queries
_SCAN_CANDIDATE_KEYWORDS = (
    "bash", "dbt", "kubernetes", "k8s", "docker", "sql", "cosmos", "query", "gke", "pod", "python"
)

# Dedicated dbt/Cosmos operators that always warrant a scan
DBT_OPERATOR_KEYWORDS = ("dbt", "cosmos")

NON_QUERY_BQ_OPERATORS = (
    "bigquerydeletedataset", "bigquerydeletetable", "bigquerycreateemptytable",
    "bigquerycreateemptydataset", "bigquerycreatetable", "bigquerycreateexternaltable",
    "bigquerygetdataset", "bigquerygetdatasettables",
    "bigquerygetdata", "bigqueryupdatetable",
    "bigquerypatchtable", "bigqueryupserttable"
)

# Task attributes inspected on generic operators (Bash, SQL, Docker, K8s, Python) for BigQuery/dbt hints
_GENERIC_OPERATOR_HINT_ATTRS = (
    "bash_command",
    "sql",
    "conn_id",
    "gcp_conn_id",
    "image",
    "cmds",
    "arguments",
    "env",
    "env_vars",
    "op_kwargs",
    "op_args",
    "templates_dict",
    "python_callable",
    "doc",
    "doc_md",
)

_BQ_DBT_HINTS = (
    "bigquery",
    "bq ",
    "bq\n",
    "bq--",
    "google.cloud.bigquery",
)

# Operators that never execute BigQuery queries and should not trigger scans.
# Note: "branch" is only skipped when the operator name does not also mention
# "sql" or "bigquery" (so BranchSQLOperator and BigQueryBranchOperator are inspected).
_SCAN_SKIP_KEYWORDS = (
    "empty", "dummy", "sensor", "branch", "trigger", "wait", "shortcircuit", "latestonly"
)


def _safe_xcom_pull(ti: object, key: str, is_mapped: bool = False) -> Any:
    """Safely pulls an XCom value for a TaskInstance, supporting mapped tasks and Airflow 2/3 signatures."""
    xcom_pull = getattr(ti, "xcom_pull", None)
    if not callable(xcom_pull):
        return None
    task_id = getattr(ti, "task_id", None)
    try:
        if is_mapped:
            map_index = getattr(ti, "map_index", None)
            try:
                return xcom_pull(task_ids=task_id, key=key, map_indexes=map_index)
            except TypeError:
                return xcom_pull(task_ids=task_id, key=key)
        return xcom_pull(task_ids=task_id, key=key)
    except Exception:
        return None


def _split_qualified_job_id(val: str) -> Tuple[Optional[str], Optional[str], str]:
    """Strips project:location. prefix and returns (project, location, stripped_job_id)."""
    if not isinstance(val, str):
        return None, None, str(val) if val is not None else ""
    s = val.strip()
    m = _QUALIFIED_JOB_ID_RE.match(s)
    if m:
        return m.group(1), m.group(2), m.group(3)
    return None, None, s


def _resolve_qualified_job_id(
    raw_job_id: str,
    default_project: Optional[str] = None,
    default_location: Optional[str] = None,
) -> Tuple[Optional[str], Optional[str], str]:
    """Resolves a potentially qualified job_id, letting explicit project/location override defaults."""
    split_p, split_l, clean_id = _split_qualified_job_id(raw_job_id)
    return split_p or default_project, split_l or default_location, clean_id


def _looks_like_unqualified_job_id(val: str) -> bool:
    if not isinstance(val, str):
        return False
    s = val.strip()
    if len(s) < 4 or len(s) > 1024 or any(c.isspace() for c in s):
        return False
    if "{{" in s or "{%" in s:
        return False
    s_lower = s.lower()
    if any(s_lower.startswith(p) for p in _KNOWN_JOB_PREFIXES) and _is_valid_bq_job_id(s):
        return True
    if bool(_UUID_RE.match(s)):
        return True
    return False


def _looks_like_job_id(val: object) -> bool:
    """
    Accepts prefixes airflow_, job_, bqjob_, bquxjob_, bqux_, script_job_, scheduled_query_, dbt_,
    UUIDs, or qualified format (proj:loc.id).
    Rejects non-job values (ok, success, done, table names, strings with spaces, unrendered templates).
    """
    if not isinstance(val, str):
        return False
    if any(c.isspace() for c in val):
        return False
    s = val.strip()
    if len(s) < 4:
        return False
    if "{{" in s or "{%" in s:
        return False

    is_qualified = ":" in s and "." in s
    max_len = 1153 if is_qualified else 1024
    if len(s) > max_len:
        return False

    m = _QUALIFIED_JOB_ID_RE.match(s)
    if m:
        _proj, loc, jid = m.group(1), m.group(2), m.group(3)
        if "_" in loc:
            return False
        return _looks_like_unqualified_job_id(jid)

    return _looks_like_unqualified_job_id(s)


def _is_valid_bq_job_id(val: object) -> bool:
    if not isinstance(val, str):
        return False
    stripped = val.strip()
    is_qualified = ":" in stripped and "." in stripped
    max_len = 1153 if is_qualified else 1024
    if not stripped or len(stripped) > max_len:
        return False
    return bool(_BQ_JOB_ID_RE.match(stripped))


def _clean_str(val: object) -> Optional[str]:
    if isinstance(val, str):
        s = val.strip()
        if "{{" in s or "{%" in s:
            return None
        if s and s.upper() not in ("PROVIDE_PROJECT_ID", "<PROVIDE_PROJECT_ID>", "NONE", "NULL"):
            return s
    return None


def _resolve_operator_name(task_instance: Optional[object], task: Optional[object] = None) -> str:
    """Resolves the Airflow operator name from task or task_instance attributes."""
    if task is not None:
        op = _clean_str(getattr(task, "operator_name", None))
        if op:
            return op
    if task_instance is not None:
        for attr in ("operator", "operator_name"):
            op = _clean_str(getattr(task_instance, attr, None))
            if op:
                return op
    if task is not None:
        cls_name = _clean_str(getattr(task.__class__, "__name__", None))
        if cls_name:
            return cls_name
    return ""


def _get_map_index(task_instance: object) -> Optional[int]:
    """Returns a non-negative integer map_index from a TaskInstance, or None."""
    map_index = getattr(task_instance, "map_index", None)
    if isinstance(map_index, int) and not isinstance(map_index, bool) and map_index >= 0:
        return map_index
    return None


def _extract_job_reference(task: Optional[object]) -> Tuple[Optional[str], Optional[str]]:
    """Extracts (project_id, location) from task attributes or configuration.jobReference."""
    if task is None:
        return None, None
    cfg = getattr(task, "configuration", None) or {}
    raw_ref = cfg.get("jobReference") if isinstance(cfg, dict) else None
    job_ref = raw_ref if isinstance(raw_ref, dict) else {}
    project_id = _clean_str(getattr(task, "project_id", None)) or _clean_str(job_ref.get("projectId"))
    location = (
        _clean_str(getattr(task, "location", None))
        or _clean_str(job_ref.get("location"))
        or _clean_str(getattr(task, "region", None))
    )
    return project_id, location


def _collect_fanout_job_ids(
    items: Any,
    validator: Any,
    project_id: Optional[str] = None,
    location: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Deduplicate fanout job IDs (order-preserving) before capping at _MAX_FANOUT_JOB_IDS."""
    entries: List[Tuple[str, Optional[str], Optional[str], str]] = []
    seen = set()
    inspected = 0
    for item in items:
        if inspected >= _MAX_FANOUT_ITEMS_INSPECTED:
            break
        inspected += 1
        if not validator(item):
            continue
        stripped_item = str(item).strip()
        split_p, split_l, clean_id = _split_qualified_job_id(stripped_item)
        if not clean_id:
            continue
        dedup_key = (split_p or project_id, split_l or location, clean_id)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        entries.append((stripped_item, split_p, split_l, clean_id))
        if len(entries) >= _MAX_FANOUT_JOB_IDS:
            break

    if not entries:
        return None

    if len(entries) == 1:
        _, split_p, split_l, clean_id = entries[0]
        return {
            "job_id": clean_id,
            "project_id": split_p or project_id,
            "location": split_l or location,
        }

    distinct_projects = {p for _, p, _, _ in entries if p}
    distinct_locations = {l for _, _, l, _ in entries if l}
    mixed_projects = len(distinct_projects) > 1 or (
        bool(project_id) and bool(distinct_projects) and any(p != project_id for p in distinct_projects)
    )
    mixed_locations = len(distinct_locations) > 1 or (
        bool(location) and bool(distinct_locations) and any(l != location for l in distinct_locations)
    )

    if mixed_projects or mixed_locations:
        job_ids = [
            stripped if (split_p or split_l) else clean_id
            for stripped, split_p, split_l, clean_id in entries
        ]
        return {
            "job_ids": job_ids,
            "project_id": project_id,
            "location": location,
        }

    resolved_project = project_id or (next(iter(distinct_projects)) if distinct_projects else None)
    resolved_location = location or (next(iter(distinct_locations)) if distinct_locations else None)
    return {
        "job_ids": [clean_id for _, _, _, clean_id in entries],
        "project_id": resolved_project,
        "location": resolved_location,
    }
