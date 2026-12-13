from __future__ import annotations

import functools
from typing import List, Optional, Tuple

from ..identifiers import (
    _BQ_DBT_HINTS,
    _BQ_IDENTIFIER_RE,
    _CAMEL_SPLIT_RE,
    _DBT_IDENTIFIER_RE,
    _GENERIC_OPERATOR_HINT_ATTRS,
    _resolve_operator_name,
)


def _to_hint_tokens(name: object) -> str:
    if not isinstance(name, str) or not name:
        return ""
    return _CAMEL_SPLIT_RE.sub(r"\1_\2", name).lower()


def _text_has_bq_hint(text: str) -> bool:
    return (
        "bigquery" in text
        or any(hint in text for hint in _BQ_DBT_HINTS)
        or bool(_BQ_IDENTIFIER_RE.search(text))
    )


def _text_has_dbt_hint(text: str) -> bool:
    return (
        "cosmos" in text
        or bool(_DBT_IDENTIFIER_RE.search(text))
    )


def _text_has_bq_or_dbt_hint(text: str) -> bool:
    return _text_has_bq_hint(text) or _text_has_dbt_hint(text)


_MAX_ATTR_COLLECTION_ITEMS = 64
_MAX_CO_CONST_ITEMS = 32
_MAX_ATTR_TEXT_BYTES = 8192
_MAX_TOTAL_ATTR_BYTES = 16384


def _append_bounded(
    parts: List[str],
    raw: object,
    *,
    max_parts: int,
    max_len: int,
    current_len: int = 0,
) -> int:
    """Clip, strip, and lowercase a string into `parts` while respecting `max_parts` and `max_len`."""
    if not isinstance(raw, str) or len(parts) >= max_parts or current_len >= max_len:
        return current_len
    clipped = raw[: max_len - current_len].strip().lower()
    if not clipped:
        return current_len
    parts.append(clipped)
    return current_len + len(clipped) + 1


def _collect_attr_texts(task: object, attrs: Tuple[str, ...], include_callables: bool = False) -> List[str]:
    concrete_texts: List[str] = []
    total_bytes = 0

    def _remaining() -> int:
        return min(_MAX_ATTR_TEXT_BYTES, _MAX_TOTAL_ATTR_BYTES - total_bytes)

    def _add_text(raw: object, *, strip: bool = True) -> None:
        nonlocal total_bytes
        rem = _remaining()
        if rem <= 0 or not isinstance(raw, str):
            return
        clipped = raw[:rem].strip().lower() if strip else raw[:rem].lower()
        if clipped:
            concrete_texts.append(clipped)
            total_bytes += len(clipped)

    def _add_joined(tokens: List[str], limit: int) -> None:
        nonlocal total_bytes
        if not tokens or limit <= 0:
            return
        joined = " ".join(tokens)[:limit]
        if joined:
            concrete_texts.append(joined)
            total_bytes += len(joined)

    for attr in attrs:
        remaining = _remaining()
        if remaining <= 0:
            break
        val = getattr(task, attr, None)
        if isinstance(val, str):
            _add_text(val)
        elif isinstance(val, (list, tuple, set)) and val:
            tokens: List[str] = []
            attr_bytes = 0
            for idx, x in enumerate(val):
                if idx >= _MAX_ATTR_COLLECTION_ITEMS or attr_bytes >= remaining:
                    break
                if isinstance(x, str):
                    attr_bytes = _append_bounded(
                        tokens, x, max_parts=_MAX_ATTR_COLLECTION_ITEMS * 2, max_len=remaining, current_len=attr_bytes
                    )
                elif x is not None:
                    for sub_attr in ("name", "value"):
                        attr_bytes = _append_bounded(
                            tokens,
                            getattr(x, sub_attr, None),
                            max_parts=_MAX_ATTR_COLLECTION_ITEMS * 2,
                            max_len=remaining,
                            current_len=attr_bytes,
                        )
            _add_joined(tokens, remaining)
        elif isinstance(val, dict) and val:
            tokens = []
            attr_bytes = 0
            for idx, (k, v) in enumerate(val.items()):
                if idx >= _MAX_ATTR_COLLECTION_ITEMS or attr_bytes >= remaining:
                    break
                for part in (k, v):
                    attr_bytes = _append_bounded(
                        tokens, part, max_parts=_MAX_ATTR_COLLECTION_ITEMS * 2, max_len=remaining, current_len=attr_bytes
                    )
            _add_joined(tokens, remaining)
        elif include_callables and callable(val):
            fn = val
            for _ in range(8):
                if isinstance(fn, functools.partial):
                    fn = fn.func
                    continue
                fn_dict = getattr(fn, "__dict__", None)
                if isinstance(fn_dict, dict) and "__wrapped__" in fn_dict:
                    wrapped = fn_dict["__wrapped__"]
                    if callable(wrapped) and wrapped is not fn:
                        fn = wrapped
                        continue
                break

            func_name = getattr(fn, "__name__", None)
            if isinstance(func_name, str) and func_name and not func_name.startswith("<"):
                _add_text(func_name, strip=False)
            _add_text(getattr(fn, "__module__", None), strip=False)
            _add_text(getattr(fn, "__doc__", None), strip=False)

            code = getattr(fn, "__code__", None)
            if code is None:
                code = getattr(getattr(fn, "__func__", None), "__code__", None)
            if _remaining() > 0 and code is not None:
                co_names = getattr(code, "co_names", ())
                rem = _remaining()
                if rem > 0 and isinstance(co_names, tuple) and co_names:
                    tokens = []
                    attr_bytes = 0
                    for idx, name in enumerate(co_names):
                        if idx >= _MAX_ATTR_COLLECTION_ITEMS or attr_bytes >= rem:
                            break
                        attr_bytes = _append_bounded(
                            tokens, name, max_parts=_MAX_ATTR_COLLECTION_ITEMS, max_len=rem, current_len=attr_bytes
                        )
                    _add_joined(tokens, rem)

                co_consts = getattr(code, "co_consts", ())
                rem = _remaining()
                if rem > 0 and isinstance(co_consts, tuple) and co_consts:
                    tokens = []
                    attr_bytes = 0
                    for const in co_consts:
                        if len(tokens) >= _MAX_CO_CONST_ITEMS or attr_bytes >= rem:
                            break
                        attr_bytes = _append_bounded(
                            tokens, const, max_parts=_MAX_CO_CONST_ITEMS, max_len=rem, current_len=attr_bytes
                        )
                    _add_joined(tokens, rem)
    return concrete_texts


def _classify_generic_hints(task: object, op_lower: str = "", task_id: str = "") -> Tuple[bool, bool]:
    """
    Classifies generic execution operator attributes and identifiers for signs of BigQuery and/or dbt usage.
    Returns (has_bq_hint, has_dbt_hint), evaluating BOTH identifiers and concrete_texts for BOTH flags
    without early-returning on identifiers.
    """
    if task is None:
        return False, False

    if not op_lower:
        op_lower = _resolve_operator_name(None, task).lower()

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

    has_bq_hint = (
        "bigquery" in identifiers
        or bool(_BQ_IDENTIFIER_RE.search(identifiers))
    )
    has_dbt_hint = (
        "cosmos" in identifiers
        or op_lower.startswith("dbt")
        or bool(_DBT_IDENTIFIER_RE.search(identifiers))
    )

    if concrete_texts:
        combined = "\n".join(concrete_texts)
        if not has_bq_hint:
            has_bq_hint = _text_has_bq_hint(combined)
        if not has_dbt_hint:
            has_dbt_hint = _text_has_dbt_hint(combined)

    return has_bq_hint, has_dbt_hint


def _has_bq_or_dbt_hint(task: object, op_lower: str = "", task_id: str = "") -> bool:
    """
    Inspects generic execution operator attributes for signs of BigQuery or dbt usage.
    Thin wrapper over _classify_generic_hints for backwards compatibility.
    """
    return any(_classify_generic_hints(task, op_lower=op_lower, task_id=task_id))


_task_is_scan_candidate = _has_bq_or_dbt_hint
