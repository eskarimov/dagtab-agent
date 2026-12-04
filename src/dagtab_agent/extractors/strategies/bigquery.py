from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from ..identifiers import (
    _clean_str,
    _collect_fanout_job_ids,
    _is_valid_bq_job_id,
    _looks_like_job_id,
    _split_qualified_job_id,
)

log = logging.getLogger(__name__)


def _extract_bigquery_id(ti: object) -> Optional[Dict[str, Any]]:
    """
    Extracts BigQuery job ID(s) from a TaskInstance via XCom or operator attributes.
    Supports single job IDs, fanout job ID lists, and mapped task instances.
    """
    try:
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
            job_id = None
            try:
                if is_mapped and hasattr(ti, "xcom_pull"):
                    try:
                        job_id = ti.xcom_pull(
                            task_ids=getattr(ti, "task_id", None), key=key, map_indexes=map_index
                        )
                    except TypeError:
                        job_id = ti.xcom_pull(task_ids=getattr(ti, "task_id", None), key=key)
                elif hasattr(ti, "xcom_pull"):
                    job_id = ti.xcom_pull(task_ids=getattr(ti, "task_id", None), key=key)
            except Exception as xcom_err:
                log.debug(f"XCom pull ({key}) failed for {getattr(ti, 'task_id', None)}: {xcom_err}")
                continue

            validator = _looks_like_job_id if key == "return_value" else _is_valid_bq_job_id

            if isinstance(job_id, list):
                fanout_meta = _collect_fanout_job_ids(
                    job_id, validator, project_id=project_id, location=location
                )
                if fanout_meta:
                    return {"provider": "gcp_bigquery", **fanout_meta}

            if validator(job_id):
                final_job_id = str(job_id).strip()
                split_p, split_l, clean_id = _split_qualified_job_id(final_job_id)
                if not project_id and split_p:
                    project_id = split_p
                if not location and split_l:
                    location = split_l
                return {
                    "provider": "gcp_bigquery",
                    "job_id": clean_id,
                    "project_id": project_id,
                    "location": location,
                }

        # Fallback to in-memory operator job ID attribute
        fallback_job_id = getattr(getattr(ti, "task", None), "job_id", None)
        if isinstance(fallback_job_id, list):
            fanout_meta = _collect_fanout_job_ids(
                fallback_job_id, _is_valid_bq_job_id, project_id=project_id, location=location
            )
            if fanout_meta:
                return {"provider": "gcp_bigquery", **fanout_meta}
        elif _is_valid_bq_job_id(fallback_job_id):
            stripped_item = str(fallback_job_id).strip()
            split_p, split_l, clean_id = _split_qualified_job_id(stripped_item)
            if not project_id and split_p:
                project_id = split_p
            if not location and split_l:
                location = split_l
            return {
                "provider": "gcp_bigquery",
                "job_id": clean_id,
                "project_id": project_id,
                "location": location,
            }
    except Exception as e:
        log.debug(f"Could not extract BQ ID for {getattr(ti, 'task_id', None)}: {e}")
    return None
