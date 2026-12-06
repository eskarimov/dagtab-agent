from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from ..identifiers import (
    _CAMEL_SPLIT_RE,
    _DBT_IDENTIFIER_RE,
    _clean_str,
    _collect_fanout_job_ids,
    _looks_like_job_id,
    _resolve_qualified_job_id,
    _safe_xcom_pull,
)

log = logging.getLogger(__name__)

_DBT_MODEL_FLAGS = ("--select", "-s", "--models", "--model", "-m")


def is_dbt_operator(op_lower: str) -> bool:
    """Returns True if operator name indicates a dedicated dbt or Cosmos operator."""
    if not isinstance(op_lower, str):
        return False
    op_clean = op_lower.lower()
    if "cosmos" in op_clean:
        return True
    camel_split = _CAMEL_SPLIT_RE.sub(r"\1_\2", op_lower).lower()
    return (
        op_clean.startswith("dbt")
        or bool(_DBT_IDENTIFIER_RE.search(op_clean))
        or bool(_DBT_IDENTIFIER_RE.search(camel_split))
    )


def _is_dedicated_dbt_or_bq_operator(task: Optional[object], task_instance: object) -> bool:
    for candidate in (
        _clean_str(getattr(task, "operator_name", None)) if task is not None else None,
        _clean_str(getattr(task_instance, "operator", None)),
        _clean_str(getattr(task_instance, "operator_name", None)),
        _clean_str(getattr(task.__class__, "__name__", None)) if task is not None else None,
    ):
        if candidate:
            if is_dbt_operator(candidate) or "bigquery" in candidate.lower():
                return True
    return False


def _extract_model_from_flags(raw_flags: object) -> Optional[str]:
    tokens: List[str] = []
    if isinstance(raw_flags, str):
        cleaned = _clean_str(raw_flags)
        if cleaned:
            tokens = cleaned.split()
    elif isinstance(raw_flags, (list, tuple, set)):
        for item in raw_flags:
            cleaned = _clean_str(item)
            if cleaned:
                tokens.extend(cleaned.split())
    if not tokens:
        return None

    models: List[str] = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        matched_eq = False
        for flag in _DBT_MODEL_FLAGS:
            prefix = f"{flag}="
            if tok.startswith(prefix):
                val = _clean_str(tok[len(prefix):])
                if val:
                    models.append(val)
                matched_eq = True
                break
        if matched_eq:
            i += 1
            continue
        if tok in _DBT_MODEL_FLAGS:
            i += 1
            while i < len(tokens) and not tokens[i].startswith("-"):
                val = _clean_str(tokens[i])
                if val:
                    models.append(val)
                i += 1
            continue
        i += 1

    return ",".join(models) if models else None


def extract_dbt_metadata(task_instance: object, task: Optional[object] = None) -> Optional[Dict[str, Any]]:
    """
    Extracts dbt model name, invocation ID, project, location, or run metadata if present
    on the task or in task instance XCom.
    """
    try:
        if task is None:
            task = getattr(task_instance, "task", None)
        metadata: Dict[str, Any] = {}

        for attr in ("model_name", "models", "select", "dbt_command", "invocation_id", "dbt_model"):
            val = getattr(task, attr, None)
            cleaned = _clean_str(val)
            if cleaned:
                metadata[attr] = cleaned
            elif isinstance(val, (list, tuple, set)) and val:
                cleaned_items = []
                for x in val:
                    c = _clean_str(x)
                    if c:
                        cleaned_items.append(c)
                if cleaned_items:
                    metadata[attr] = ",".join(cleaned_items)

        if "dbt_model" not in metadata:
            model = (
                metadata.get("model_name")
                or metadata.get("models")
                or metadata.get("select")
                or _extract_model_from_flags(getattr(task, "dbt_cmd_flags", None))
            )
            if model:
                metadata["dbt_model"] = model

        if isinstance(metadata.get("dbt_model"), str) and len(metadata["dbt_model"]) > 256:
            metadata["dbt_model"] = metadata["dbt_model"][:253].rstrip(", ") + "..."

        project_id = _clean_str(getattr(task, "project_id", None))
        location = _clean_str(getattr(task, "location", None)) or _clean_str(getattr(task, "region", None))
        dataset = _clean_str(getattr(task, "dataset", None))

        profile_config = getattr(task, "profile_config", None)
        if profile_config is not None:
            if not project_id:
                project_id = _clean_str(getattr(profile_config, "project_id", None))
            if not location:
                location = _clean_str(getattr(profile_config, "location", None)) or _clean_str(getattr(profile_config, "region", None))

            profile_args = getattr(profile_config, "profile_args", None)
            if not isinstance(profile_args, dict):
                profile_mapping = getattr(profile_config, "profile_mapping", None)
                profile_args = getattr(profile_mapping, "profile_args", None) if profile_mapping is not None else None

            if isinstance(profile_args, dict):
                if not project_id:
                    project_id = _clean_str(profile_args.get("project")) or _clean_str(profile_args.get("project_id"))
                if not location:
                    location = _clean_str(profile_args.get("location")) or _clean_str(profile_args.get("region"))
                if not dataset:
                    dataset = _clean_str(profile_args.get("dataset"))

        task_profile_args = getattr(task, "profile_args", None)
        if isinstance(task_profile_args, dict):
            if not project_id:
                project_id = _clean_str(task_profile_args.get("project")) or _clean_str(task_profile_args.get("project_id"))
            if not location:
                location = _clean_str(task_profile_args.get("location")) or _clean_str(task_profile_args.get("region"))
            if not dataset:
                dataset = _clean_str(task_profile_args.get("dataset"))

        if project_id:
            metadata["project_id"] = project_id
        if location:
            metadata["location"] = location
        if dataset:
            metadata["dataset"] = dataset

        if hasattr(task_instance, "xcom_pull"):
            try:
                map_index = getattr(task_instance, "map_index", None)
                is_mapped = (
                    isinstance(map_index, int)
                    and not isinstance(map_index, bool)
                    and map_index >= 0
                )

                xcom_keys = (
                    ("job_id", "bigquery_job_id", "return_value")
                    if _is_dedicated_dbt_or_bq_operator(task, task_instance)
                    else ("job_id", "bigquery_job_id")
                )
                for key in xcom_keys:
                    val = _safe_xcom_pull(task_instance, key, is_mapped)
                    if isinstance(val, str) and _looks_like_job_id(val):
                        p, l, jid = _resolve_qualified_job_id(
                            val,
                            default_project=metadata.get("project_id"),
                            default_location=metadata.get("location"),
                        )
                        if jid:
                            metadata["job_id"] = jid
                            if p:
                                metadata["project_id"] = p
                            if l:
                                metadata["location"] = l
                            break
                    elif isinstance(val, (list, tuple, set)):
                        fanout_meta = _collect_fanout_job_ids(
                            val,
                            _looks_like_job_id,
                            project_id=metadata.get("project_id"),
                            location=metadata.get("location"),
                        )
                        if fanout_meta:
                            if fanout_meta.get("project_id"):
                                metadata["project_id"] = fanout_meta["project_id"]
                            if fanout_meta.get("location"):
                                metadata["location"] = fanout_meta["location"]
                            if "job_id" in fanout_meta:
                                metadata["job_id"] = fanout_meta["job_id"]
                            elif "job_ids" in fanout_meta:
                                metadata["job_ids"] = fanout_meta["job_ids"]
                            break
            except Exception:
                pass

        # Check direct job_id attribute on task
        if "job_id" not in metadata and "job_ids" not in metadata:
            task_job_id = _clean_str(getattr(task, "job_id", None)) or _clean_str(getattr(task, "bigquery_job_id", None))
            if task_job_id and _looks_like_job_id(task_job_id):
                p, l, jid = _resolve_qualified_job_id(
                    task_job_id,
                    default_project=metadata.get("project_id"),
                    default_location=metadata.get("location"),
                )
                if jid:
                    metadata["job_id"] = jid
                    if p:
                        metadata["project_id"] = p
                    if l:
                        metadata["location"] = l

        return metadata if metadata else None
    except Exception as e:
        log.debug(f"Error extracting dbt metadata: {e}")
        return None
