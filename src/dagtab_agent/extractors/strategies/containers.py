from __future__ import annotations

from typing import List, Optional, Tuple

from ..identifiers import (
    _BQ_DBT_HINTS,
    _BQ_IDENTIFIER_RE,
    _CAMEL_SPLIT_RE,
    _DBT_IDENTIFIER_RE,
    _GENERIC_OPERATOR_HINT_ATTRS,
)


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


_MAX_ATTR_COLLECTION_ITEMS = 64
_MAX_ATTR_TEXT_BYTES = 8192
_MAX_TOTAL_ATTR_BYTES = 16384


def _collect_attr_texts(task: object, attrs: Tuple[str, ...], include_callables: bool = False) -> List[str]:
    concrete_texts: List[str] = []
    total_bytes = 0
    for attr in attrs:
        if total_bytes >= _MAX_TOTAL_ATTR_BYTES:
            break
        val = getattr(task, attr, None)
        remaining = min(_MAX_ATTR_TEXT_BYTES, _MAX_TOTAL_ATTR_BYTES - total_bytes)
        if remaining <= 0:
            break
        if isinstance(val, str):
            clipped = val[:remaining].strip().lower()
            if clipped:
                concrete_texts.append(clipped)
                total_bytes += len(clipped)
        elif isinstance(val, (list, tuple, set)) and val:
            tokens: List[str] = []
            attr_bytes = 0
            for idx, x in enumerate(val):
                if idx >= _MAX_ATTR_COLLECTION_ITEMS or attr_bytes >= remaining:
                    break
                if isinstance(x, str):
                    clipped = x[: remaining - attr_bytes].strip().lower()
                    if clipped:
                        tokens.append(clipped)
                        attr_bytes += len(clipped) + 1
                elif x is not None:
                    for sub_attr in ("name", "value"):
                        if attr_bytes >= remaining:
                            break
                        sub_val = getattr(x, sub_attr, None)
                        if isinstance(sub_val, str):
                            clipped = sub_val[: remaining - attr_bytes].strip().lower()
                            if clipped:
                                tokens.append(clipped)
                                attr_bytes += len(clipped) + 1
            if tokens:
                joined = " ".join(tokens)[:remaining]
                if joined:
                    concrete_texts.append(joined)
                    total_bytes += len(joined)
        elif isinstance(val, dict) and val:
            tokens = []
            attr_bytes = 0
            for idx, (k, v) in enumerate(val.items()):
                if idx >= _MAX_ATTR_COLLECTION_ITEMS or attr_bytes >= remaining:
                    break
                pair: List[str] = []
                for part in (k, v):
                    if attr_bytes >= remaining:
                        break
                    if isinstance(part, str):
                        clipped = part[: remaining - attr_bytes].strip().lower()
                        if clipped:
                            pair.append(clipped)
                            attr_bytes += len(clipped) + 1
                if pair:
                    tokens.append(" ".join(pair))
            if tokens:
                joined = " ".join(tokens)[:remaining]
                if joined:
                    concrete_texts.append(joined)
                    total_bytes += len(joined)
        elif include_callables and callable(val):
            func_name = getattr(val, "__name__", None)
            if isinstance(func_name, str) and func_name and not func_name.startswith("<"):
                clipped = func_name[:remaining].lower()
                concrete_texts.append(clipped)
                total_bytes += len(clipped)
                remaining = min(_MAX_ATTR_TEXT_BYTES, _MAX_TOTAL_ATTR_BYTES - total_bytes)
            func_doc = getattr(val, "__doc__", None)
            if remaining > 0 and isinstance(func_doc, str) and func_doc:
                clipped = func_doc[:remaining].lower()
                concrete_texts.append(clipped)
                total_bytes += len(clipped)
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
