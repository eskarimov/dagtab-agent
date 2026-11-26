from __future__ import annotations

import re
from typing import List, Optional, Tuple

from ..identifiers import (
    _BQ_DBT_HINTS,
    _BQ_IDENTIFIER_RE,
    _DBT_IDENTIFIER_RE,
    _GENERIC_OPERATOR_HINT_ATTRS,
)

_CAMEL_SPLIT_RE = re.compile(r"([a-z0-9])([A-Z])")


def _to_hint_tokens(name: object) -> str:
    if not isinstance(name, str) or not name:
        return ""
    return _CAMEL_SPLIT_RE.sub(r"\1_\2", name).lower()


def _text_has_bq_or_dbt_hint(text: str) -> bool:
    return (
        "bigquery" in text
        or "cosmos" in text
        or any(hint in text for hint in _BQ_DBT_HINTS)
        or bool(_BQ_IDENTIFIER_RE.search(text))
        or bool(_DBT_IDENTIFIER_RE.search(text))
    )


def _collect_attr_texts(task: object, attrs: Tuple[str, ...], include_callables: bool = False) -> List[str]:
    concrete_texts: List[str] = []
    for attr in attrs:
        val = getattr(task, attr, None)
        if isinstance(val, str) and val.strip():
            concrete_texts.append(val.strip().lower())
        elif isinstance(val, (list, tuple, set)) and val:
            tokens = []
            for x in val:
                if isinstance(x, str) and x.strip():
                    tokens.append(x.strip().lower())
                elif x is not None:
                    name = getattr(x, "name", None)
                    if isinstance(name, str) and name.strip():
                        tokens.append(name.strip().lower())
                    value = getattr(x, "value", None)
                    if isinstance(value, str) and value.strip():
                        tokens.append(value.strip().lower())
            if tokens:
                concrete_texts.append(" ".join(tokens))
        elif isinstance(val, dict) and val:
            tokens = []
            for k, v in val.items():
                pair = []
                if isinstance(k, str) and k.strip():
                    pair.append(k.strip().lower())
                if isinstance(v, str) and v.strip():
                    pair.append(v.strip().lower())
                if pair:
                    tokens.append(" ".join(pair))
            if tokens:
                concrete_texts.append(" ".join(tokens))
        elif include_callables and callable(val):
            func_name = getattr(val, "__name__", None)
            if isinstance(func_name, str) and func_name and not func_name.startswith("<"):
                concrete_texts.append(func_name.lower())
            func_doc = getattr(val, "__doc__", None)
            if isinstance(func_doc, str) and func_doc:
                concrete_texts.append(func_doc.lower())
    return concrete_texts


def _has_bq_or_dbt_hint(task: object, op_lower: str = "", task_id: str = "") -> bool:
    """
    Inspects generic execution operator attributes for signs of BigQuery or dbt usage.
    If no concrete attributes are set on the task (e.g., bare mock in tests),
    checks operator class, module name, or task_id for BigQuery/dbt keywords before
    considering it a scan candidate.
    """
    if task is None:
        return False

    if not op_lower:
        op_name = getattr(task, "operator_name", None)
        if isinstance(op_name, str) and op_name:
            op_lower = op_name.lower()
        else:
            cls_name = getattr(task.__class__, "__name__", "")
            op_lower = cls_name.lower() if isinstance(cls_name, str) else ""

    is_container_op = any(k in op_lower for k in ("gkestartpodoperator", "kubernetespodoperator", "dockeroperator"))
    attrs = (
        ("cmds", "arguments", "command", "image", "env_vars", "environment")
        if is_container_op
        else _GENERIC_OPERATOR_HINT_ATTRS
    )
    concrete_texts = _collect_attr_texts(task, attrs, include_callables=not is_container_op)

    t_id = task_id or getattr(task, "task_id", "") or ""
    t_id_tokens = _to_hint_tokens(t_id)
    raw_op_name = getattr(task, "operator_name", "")
    op_tokens = _to_hint_tokens(raw_op_name) if isinstance(raw_op_name, str) and raw_op_name else op_lower
    cls_tokens = _to_hint_tokens(getattr(task.__class__, "__name__", ""))
    mod_name = getattr(task.__class__, "__module__", "").lower()
    identifiers = f"{op_lower} {op_tokens} {cls_tokens} {mod_name} {t_id_tokens}"
    if (
        "bigquery" in identifiers
        or "cosmos" in identifiers
        or op_lower.startswith("dbt")
        or bool(_BQ_IDENTIFIER_RE.search(identifiers))
        or bool(_DBT_IDENTIFIER_RE.search(identifiers))
    ):
        return True

    if concrete_texts:
        combined = "\n".join(concrete_texts)
        return _text_has_bq_or_dbt_hint(combined)

    return False


_task_is_scan_candidate = _has_bq_or_dbt_hint
