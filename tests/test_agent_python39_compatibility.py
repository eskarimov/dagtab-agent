import ast
import importlib
import inspect
import os
import shutil
import subprocess
import sys
import threading
import time
import typing
from unittest.mock import patch, MagicMock

import pytest

import dagtab_agent
import dagtab_agent.client as agent_client
import dagtab_agent.extractors as agent_extractors
import dagtab_agent.listener as agent_listener


def _discover_agent_modules():
    agent_pkg_dir = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "src", "dagtab_agent")
    )
    modules = []
    for root, _dirs, files in os.walk(agent_pkg_dir):
        if "__pycache__" in root:
            continue
        for fname in sorted(files):
            if not fname.endswith(".py"):
                continue
            full_path = os.path.join(root, fname)
            rel_path = os.path.relpath(full_path, os.path.dirname(agent_pkg_dir))
            parts = rel_path[:-3].split(os.sep)
            if parts[-1] == "__init__":
                parts = parts[:-1]
            mod_name = ".".join(parts)
            modules.append((mod_name, full_path))
    return sorted(modules)


def test_agent_modules_import_and_annotations_inspectable():
    """All agent modules recursively can be imported and their type annotations inspected without TypeError.
    Specifically checks that PEP 604 union types (|) or deferred annotations do not crash
    when inspected with typing.get_type_hints.
    """
    discovered = _discover_agent_modules()
    assert len(discovered) >= 10

    for mod_name, _path in discovered:
        mod = importlib.import_module(mod_name)
        for _name, obj in inspect.getmembers(mod):
            if inspect.isfunction(obj) and obj.__module__ == mod.__name__:
                hints = typing.get_type_hints(obj)
                assert isinstance(hints, dict)
            elif inspect.isclass(obj) and obj.__module__ == mod.__name__:
                for _m_name, m_obj in inspect.getmembers(obj, predicate=inspect.isfunction):
                    if m_obj.__module__ == mod.__name__:
                        hints = typing.get_type_hints(m_obj)
                        assert isinstance(hints, dict)

    # Explicit check on _clean_str return hint
    clean_str_hints = typing.get_type_hints(agent_extractors._clean_str)
    assert "return" in clean_str_hints


def test_all_agent_files_ast_python39_compatible():
    """All .py files recursively under agent/src/dagtab_agent/ must avoid Python 3.10+ syntax."""
    discovered = _discover_agent_modules()
    assert discovered

    def _has_bitor_in_node(node):
        for sub in ast.walk(node):
            if isinstance(sub, ast.BinOp) and isinstance(sub.op, ast.BitOr):
                return True
        return False

    for mod_name, path in discovered:
        with open(path, "r", encoding="utf-8") as fh:
            source = fh.read()
        tree = ast.parse(source, filename=path)

        # Require `from __future__ import annotations`
        has_future_annotations = any(
            isinstance(n, ast.ImportFrom)
            and n.module == "__future__"
            and any(alias.name == "annotations" for alias in n.names)
            for n in tree.body
        )
        assert has_future_annotations, f"{mod_name} ({path}) is missing `from __future__ import annotations`"

        for node in ast.walk(tree):
            # Python 3.10+ match/case
            if hasattr(ast, "Match") and isinstance(node, ast.Match):
                pytest.fail(f"{mod_name} uses Python 3.10+ match/case statement")
            # PEP 604 X | Y in annotations
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.returns and _has_bitor_in_node(node.returns):
                    pytest.fail(f"{mod_name}:{node.name} uses PEP 604 `|` in return annotation")
                for arg in node.args.posonlyargs + node.args.args + node.args.kwonlyargs:
                    if arg.annotation and _has_bitor_in_node(arg.annotation):
                        pytest.fail(f"{mod_name}:{node.name} uses PEP 604 `|` in arg annotation")
            elif isinstance(node, ast.AnnAssign) and node.annotation and _has_bitor_in_node(node.annotation):
                pytest.fail(f"{mod_name} uses PEP 604 `|` in variable annotation")
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in ("isinstance", "issubclass")
                and len(node.args) >= 2
                and _has_bitor_in_node(node.args[1])
            ):
                pytest.fail(f"{mod_name} uses PEP 604 `|` in {node.func.id}()")


def test_agent_test_files_have_zero_backend_imports():
    """Agent tests executed in Python 3.9 CI must never import backend.* (AGENTS.md Rule 25)."""
    tests_dir = os.path.dirname(__file__)
    for fname in sorted(os.listdir(tests_dir)):
        if not fname.endswith(".py"):
            continue
        if not (fname.startswith("test_agent_") or fname in ("test_extractors.py", "test_operator_extraction_hardening.py")):
            continue
        path = os.path.join(tests_dir, fname)
        with open(path, "r", encoding="utf-8") as fh:
            tree = ast.parse(fh.read(), filename=path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("backend"), f"{fname} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("backend"), f"{fname} imports from {node.module}"


def test_python39_direct_subprocess_evaluation():
    """If Python 3.9 is installed on the system (e.g. macOS /usr/bin/python3),
    verify directly via subprocess that all agent modules compile and extractors evaluate on Python 3.9.
    """
    py39_path = shutil.which("python3.9") or "/usr/bin/python3"
    try:
        proc = subprocess.run(
            [py39_path, "--version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        version_str = proc.stdout or proc.stderr
        if "Python 3.9" not in version_str:
            pytest.skip(f"{py39_path} is not Python 3.9 ({version_str.strip()})")
    except Exception:
        pytest.skip(f"Could not execute {py39_path}")

    code = """
import ast
import importlib
import inspect
import os
import sys
import types
import typing

pkg_dir = os.path.join(os.environ["AGENT_SRC"], "dagtab_agent")
mod_names = []
for root, _dirs, files in os.walk(pkg_dir):
    if "__pycache__" in root:
        continue
    for fname in sorted(files):
        if not fname.endswith(".py"):
            continue
        full_path = os.path.join(root, fname)
        with open(full_path, "r", encoding="utf-8") as fh:
            ast.parse(fh.read(), filename=full_path)
        rel = os.path.relpath(full_path, os.environ["AGENT_SRC"])
        parts = rel[:-3].split(os.sep)
        if parts[-1] == "__init__":
            parts = parts[:-1]
        mod_names.append(".".join(parts))

from dagtab_agent.extractors import _clean_str, _has_bq_or_dbt_hint, extract_job_metadata
hints = typing.get_type_hints(_clean_str)
assert 'return' in hints

# Provide minimal requests stub only if bare system Python 3.9 lacks requests installed
try:
    import requests  # noqa: F401
except ImportError:
    req_stub = types.ModuleType("requests")
    exc_stub = types.ModuleType("requests.exceptions")
    exc_stub.ConnectionError = ConnectionError
    exc_stub.Timeout = TimeoutError
    req_stub.exceptions = exc_stub
    req_stub.Session = object
    sys.modules["requests"] = req_stub
    sys.modules["requests.exceptions"] = exc_stub

for mod_name in sorted(mod_names):
    mod = importlib.import_module(mod_name)
    for _name, obj in inspect.getmembers(mod):
        if inspect.isfunction(obj) and obj.__module__ == mod.__name__:
            typing.get_type_hints(obj)
        elif inspect.isclass(obj) and obj.__module__ == mod.__name__:
            for _m_name, m_obj in inspect.getmembers(obj, predicate=inspect.isfunction):
                if m_obj.__module__ == mod.__name__:
                    typing.get_type_hints(m_obj)

print("PYTHON39_COMPAT_OK")
"""
    agent_src = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "src")
    )
    env = os.environ.copy()
    env["AGENT_SRC"] = agent_src
    env["PYTHONPATH"] = f"{agent_src}:{env.get('PYTHONPATH', '')}"

    res = subprocess.run(
        [py39_path, "-c", code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        check=False,
    )
    assert res.returncode == 0, f"Python 3.9 evaluation failed: {res.stderr}"
    assert "PYTHON39_COMPAT_OK" in res.stdout


def test_send_event_and_batch_do_not_call_thread_join():
    """send_event and send_events_batch must spawn daemon threads in fire-and-forget mode
    and MUST NOT call thread.join().
    """
    # 1. AST static analysis to ensure thread.join is not present in send_event/send_events_batch bodies
    client_file = agent_client.__file__
    with open(client_file, "r") as f:
        tree = ast.parse(f.read())

    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in ("send_event", "send_events_batch"):
            for child in ast.walk(node):
                if isinstance(child, ast.Call):
                    func = child.func
                    if isinstance(func, ast.Attribute) and func.attr == "join":
                        pytest.fail(f"{node.name} contains a call to .join(): {ast.dump(child)}")

    # 2. Runtime verification: mock Thread.join and assert it is never called
    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key-fire-and-forget", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.post") as mock_post, \
         patch.object(threading.Thread, "join") as mock_thread_join:
        
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = "ok"
        mock_post.return_value = mock_resp

        # send_event call
        t1 = agent_client.send_event({"dag_id": "test_dag", "task_id": "t1"})
        assert t1 is not None
        assert t1.daemon is True
        mock_thread_join.assert_not_called()

        # send_events_batch call
        t2 = agent_client.send_events_batch([{"dag_id": "test_dag", "task_id": "t1"}, {"dag_id": "test_dag", "task_id": "t2"}])
        assert t2 is not None
        assert t2.daemon is True
        mock_thread_join.assert_not_called()

        # Clean up background threads
        t1.join(timeout=1.0)
        t2.join(timeout=1.0)


def test_send_event_is_non_blocking_fire_and_forget():
    """send_event returns immediately even when requests.post experiences high latency."""
    def slow_post(*args, **kwargs):
        time.sleep(0.4)
        resp = MagicMock()
        resp.status_code = 200
        resp.text = "ok"
        return resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.post", side_effect=slow_post):

        start = time.monotonic()
        thread = agent_client.send_event({"dag_id": "test_dag", "task_id": "task_1"})
        elapsed = time.monotonic() - start

        # Must return in under 50ms, not blocking for the 400ms request
        assert elapsed < 0.05
        if thread:
            thread.join(timeout=1.0)


def test_tightened_bq_dbt_hints_reject_unrelated_gcp_strings():
    """Generic operators with unrelated 'gcp' or 'google_cloud' in commands or arguments
    must NOT trigger BigQuery scan attribution.
    """
    from datetime import datetime, timezone

    # 1. BashOperator with "gcp" in command (e.g. gcp-storage sync or generic gcp script)
    mock_ti = MagicMock()
    mock_ti.task_id = "gcp_sync_task"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.bash_command = "bash run_gcp_backup.sh --bucket=my-bucket"
    mock_ti.task = mock_task

    meta = agent_extractors.extract_job_metadata(mock_ti)
    assert meta is None, f"Expected None for generic gcp script, got {meta}"

    # 2. BashOperator with "google_cloud" in command (e.g. pip install google_cloud_storage)
    mock_task.bash_command = "pip install google_cloud_storage && python sync_files.py"
    meta = agent_extractors.extract_job_metadata(mock_ti)
    assert meta is None, f"Expected None for google_cloud storage script, got {meta}"

    # 3. BashOperator with generic command and no bq/dbt hints
    mock_task.bash_command = "echo 'Starting daily ETL' && curl -s https://example.com/api"
    meta = agent_extractors.extract_job_metadata(mock_ti)
    assert meta is None


def test_task_without_concrete_texts_checks_class_module_and_task_id():
    """When a task has no concrete texts/arguments inspected, _has_bq_or_dbt_hint must check
    operator class name, module name, or task_id before triggering a scan candidate.
    """
    from datetime import datetime, timezone

    # Task with unrelated task_id and no concrete texts -> NOT a scan candidate
    ti_unrelated = MagicMock()
    ti_unrelated.task_id = "cleanup_old_data"
    ti_unrelated.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti_unrelated.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    task_unrelated = MagicMock()
    task_unrelated.operator_name = "BashOperator"
    task_unrelated.__class__.__name__ = "BashOperator"
    task_unrelated.bash_command = ""
    ti_unrelated.task = task_unrelated

    assert agent_extractors.extract_job_metadata(ti_unrelated) is None

    # Task with dbt in task_id and no concrete texts -> scan candidate
    ti_dbt_id = MagicMock()
    ti_dbt_id.task_id = "run_dbt_staging_models"
    ti_dbt_id.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti_dbt_id.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    task_dbt_id = MagicMock()
    task_dbt_id.operator_name = "BashOperator"
    task_dbt_id.bash_command = ""
    ti_dbt_id.task = task_dbt_id

    meta_dbt = agent_extractors.extract_job_metadata(ti_dbt_id)
    assert meta_dbt is not None
    assert meta_dbt["provider"] == "gcp_bigquery_scan"


def test_allow_unlabeled_only_set_for_bq_execution_operators_not_failed_before_query():
    """allow_unlabeled=True must only be set for BigQuery execution operators that did not fail
    before query execution. Non-execution operators, non-BQ operators, or tasks failing before
    query execution must NOT have allow_unlabeled=True.
    """
    from datetime import datetime, timezone

    # 1. BigQueryInsertJobOperator that succeeded (xcom_pull returns None fallback to scan)
    ti_bq_success = MagicMock()
    ti_bq_success.task_id = "bq_insert_task"
    ti_bq_success.state = "success"
    ti_bq_success.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti_bq_success.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    ti_bq_success.xcom_pull.return_value = None

    task_bq = MagicMock()
    task_bq.operator_name = "BigQueryInsertJobOperator"
    task_bq.project_id = "my-gcp-project"
    task_bq.location = "US"
    task_bq.job_id = None
    ti_bq_success.task = task_bq

    meta_success = agent_extractors.extract_job_metadata(ti_bq_success)
    assert meta_success is not None
    assert meta_success["provider"] == "gcp_bigquery_scan"
    assert meta_success.get("allow_unlabeled") is True

    # 2. BigQueryInsertJobOperator that failed BEFORE query execution (0 duration / no query context)
    ti_bq_fail_before = MagicMock()
    ti_bq_fail_before.task_id = "bq_fail_early"
    ti_bq_fail_before.state = "failed"
    ti_bq_fail_before.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti_bq_fail_before.end_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)  # 0 duration
    ti_bq_fail_before.xcom_pull.return_value = None

    task_fail = MagicMock()
    task_fail.operator_name = "BigQueryInsertJobOperator"
    task_fail.project_id = "my-gcp-project"
    task_fail.location = "US"
    task_fail.job_id = None
    task_fail.configuration = None
    task_fail.sql = None
    ti_bq_fail_before.task = task_fail

    meta_fail_before = agent_extractors.extract_job_metadata(ti_bq_fail_before)
    assert meta_fail_before is not None
    assert meta_fail_before.get("allow_unlabeled") is not True

    # 3. Generic BashOperator running dbt -> allow_unlabeled MUST NOT be set
    ti_dbt = MagicMock()
    ti_dbt.task_id = "dbt_run_task"
    ti_dbt.state = "success"
    ti_dbt.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti_dbt.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    task_dbt = MagicMock()
    task_dbt.operator_name = "BashOperator"
    task_dbt.bash_command = "dbt run --select tag:hourly"
    ti_dbt.task = task_dbt

    meta_dbt = agent_extractors.extract_job_metadata(ti_dbt)
    assert meta_dbt is not None
    assert meta_dbt.get("allow_unlabeled") is not True
