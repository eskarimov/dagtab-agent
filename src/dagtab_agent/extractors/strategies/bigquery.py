from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from ..identifiers import (
    _clean_str,
    _collect_fanout_job_ids,
    _is_valid_bq_job_id,
    _looks_like_job_id,
    _resolve_qualified_job_id,
    _safe_xcom_pull,
)

log = logging.getLogger(__name__)


def _extract_bigquery_id(ti: object, task: Optional[object] = None) -> Optional[Dict[str, Any]]:
    """
    Extracts BigQuery job ID(s) from a TaskInstance via XCom or operator attributes.
    Supports single job IDs, fanout job ID lists, and mapped task instances.
    """
    try:
        if task is None:
            task = getattr(ti, "task", None)
        cfg = getattr(task, "configuration", None) or {}
        raw_ref = cfg.get("jobReference") if isinstance(cfg, dict) else None
        job_ref = raw_ref if isinstance(raw_ref, dict) else {}
        project_id = _clean_str(getattr(task, "project_id", None)) or _clean_str(job_ref.get("projectId"))
        location = (
            _clean_str(getattr(task, "location", None))
            or _clean_str(job_ref.get("location"))
            or _clean_str(getattr(task, "region", None))
        )
        map_index = getattr(ti, "map_index", None)
        is_mapped = (
            isinstance(map_index, int)
            and not isinstance(map_index, bool)
            and map_index >= 0
        )

        op_name = (
            _clean_str(getattr(task, "operator_name", None))
            or _clean_str(getattr(ti, "operator", None))
            or _clean_str(getattr(ti, "operator_name", None))
            or _clean_str(getattr(task.__class__, "__name__", None) if task is not None else None)
            or ""
        ).lower()

        # Deferrable BigQuery check operators push the id under 'job_id';
        # BigQueryInsertJobOperator returns it as 'return_value'.
        xcom_keys = ("job_id",) if ("getd" in op_name or "sqlexecute" in op_name) else ("job_id", "return_value")

        for key in xcom_keys:
            job_id = _safe_xcom_pull(ti, key, is_mapped)

            validator = _looks_like_job_id if key == "return_value" else _is_valid_bq_job_id

            if isinstance(job_id, list):
                fanout_meta = _collect_fanout_job_ids(
                    job_id, validator, project_id=project_id, location=location
                )
                if fanout_meta:
                    return {"provider": "gcp_bigquery", **fanout_meta}

            if validator(job_id):
                final_job_id = str(job_id).strip()
                resolved_project, resolved_location, clean_id = _resolve_qualified_job_id(
                    final_job_id,
                    default_project=project_id,
                    default_location=location,
                )
                return {
                    "provider": "gcp_bigquery",
                    "job_id": clean_id,
                    "project_id": resolved_project,
                    "location": resolved_location,
                }

        # Fallback to in-memory operator job ID attribute
        fallback_job_id = getattr(task, "job_id", None)
        if isinstance(fallback_job_id, list):
            fanout_meta = _collect_fanout_job_ids(
                fallback_job_id, _is_valid_bq_job_id, project_id=project_id, location=location
            )
            if fanout_meta:
                return {"provider": "gcp_bigquery", **fanout_meta}
        elif _is_valid_bq_job_id(fallback_job_id):
            stripped_item = str(fallback_job_id).strip()
            resolved_project, resolved_location, clean_id = _resolve_qualified_job_id(
                stripped_item,
                default_project=project_id,
                default_location=location,
            )
            return {
                "provider": "gcp_bigquery",
                "job_id": clean_id,
                "project_id": resolved_project,
                "location": resolved_location,
            }
    except Exception as e:
        log.debug(f"Could not extract BQ ID for {getattr(ti, 'task_id', None)}: {e}")
    return None
