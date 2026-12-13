import inspect
import json
import os
import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
import pytest

from dagtab_agent.boundary import never_crash_pipeline
from dagtab_agent.client import (
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_TOTAL_SEND_BUDGET,
    _get_config,
    _get_single_api_url,
    _send_async,
    _send_batch_async,
    diagnose,
    send_events_batch,
)
from dagtab_agent.extractors import (
    extract_job_metadata,
    _clean_str,
    _looks_like_job_id,
    _is_valid_bq_job_id,
    _has_bq_or_dbt_hint,
    _resolve_principal,
)
from dagtab_agent.extractors.strategies.dbt import extract_dbt_metadata
from dagtab_agent.listener import CostAgentListener, _handle_task_completion


# ===========================================================================
# 1. agent/extractors/identifiers.py fixes
# ===========================================================================

def test_clean_str_rejects_unrendered_jinja():
    assert _clean_str("{{ params.project_id }}") is None
    assert _clean_str("{{ task_instance.xcom_pull() }}") is None
    assert _clean_str("{% if True %}proj{% endif %}") is None
    assert _clean_str("  valid-project-id  ") == "valid-project-id"
    assert _clean_str("PROVIDE_PROJECT_ID") is None
    assert _clean_str("NONE") is None
    assert _clean_str("NULL") is None


def test_looks_like_job_id_length_and_jinja_rejections():
    # Length < 4
    assert _looks_like_job_id("job") is False
    assert _looks_like_job_id("ok") is False
    assert _looks_like_job_id("") is False

    # Spaces anywhere
    assert _looks_like_job_id(" job_123") is False
    assert _looks_like_job_id("job_123 ") is False
    assert _looks_like_job_id("job 123") is False

    # Unrendered Jinja
    assert _looks_like_job_id("{{ task.xcom_pull() }}") is False
    assert _looks_like_job_id("{% tag %}") is False


def test_looks_like_job_id_qualified_location_and_dataset_distinction():
    # Locations with underscores indicate dataset names (e.g. analytics_prod, my_dataset) -> REJECT
    assert _looks_like_job_id("my-project:analytics_prod.dim_users") is False
    assert _looks_like_job_id("my-project:my_dataset.job_table") is False
    assert _looks_like_job_id("my-project:my_dataset.bqux_123") is False

    # Locations without underscore, but table name in job ID position -> REJECT
    assert _looks_like_job_id("my-project:analytics.dim_users") is False
    assert _looks_like_job_id("my-project:US.customers_table") is False

    # Valid GCP locations + valid job IDs -> ACCEPT
    assert _looks_like_job_id("my-proj:EU.job_x") is True
    assert _looks_like_job_id("my-proj:us-central1.bquxjob_123") is True
    assert _looks_like_job_id("my-proj:US.airflow_123") is True
    assert _looks_like_job_id("my-project:analytics.bquxjob_123") is True
    assert _looks_like_job_id("custom-proj:europe-west1.c56a4180-65aa-42ec-a945-5fd21dec0538") is True


def test_is_valid_bq_job_id_qualified_allows_1153_chars():
    # 1024 char job id portion + project (10) + ":" + loc (12) + "." = 1048 chars
    long_jid = "a" * 1024
    qualified_long = f"my-project:europe-west1.{long_jid}"
    assert len(qualified_long) <= 1153
    assert _is_valid_bq_job_id(qualified_long) is True
    assert _looks_like_job_id(f"my-project:europe-west1.job_{'x'*1000}") is True

    # Exceeding 1153 chars when qualified fails
    oversized_qualified = f"my-project:europe-west1.{'x' * 1140}"
    assert len(oversized_qualified) > 1153
    assert _is_valid_bq_job_id(oversized_qualified) is False
    assert _looks_like_job_id(oversized_qualified) is False

    # Unqualified allows up to 1024, fails at 1025
    assert _is_valid_bq_job_id("job_" + "x" * 1020) is True
    assert _is_valid_bq_job_id("job_" + "x" * 1021) is False
    assert _looks_like_job_id("job_" + "x" * 1020) is True
    assert _looks_like_job_id("job_" + "x" * 1021) is False


# ===========================================================================
# 3. agent/extractors/strategies/dbt.py fixes
# ===========================================================================

def test_dbt_mapped_task_instance_uses_map_indexes():
    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_mapped_task"
    mock_ti.map_index = 4

    pulled_keys = []

    def mock_xcom(task_ids=None, key=None, map_indexes=None):
        pulled_keys.append((key, map_indexes))
        if key == "job_id" and map_indexes == 4:
            return "bquxjob_mapped_99"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom
    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunLocalOperator"
    mock_ti.task = mock_task

    meta = extract_dbt_metadata(mock_ti, mock_task)
    assert meta is not None
    assert meta["job_id"] == "bquxjob_mapped_99"
    assert ("job_id", 4) in pulled_keys


def test_dbt_does_not_check_task_job_id_if_already_in_metadata():
    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_task"
    mock_ti.map_index = None

    def mock_xcom(task_ids=None, key=None, **kw):
        if key == "job_id":
            return "job_from_xcom_111"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom
    mock_task = MagicMock()
    mock_task.job_id = "job_from_task_attr_222"
    mock_ti.task = mock_task

    meta = extract_dbt_metadata(mock_ti, mock_task)
    assert meta is not None
    assert meta["job_id"] == "job_from_xcom_111"


def test_dbt_does_not_pull_unused_invocation_id_xcom_and_survives_xcom_errors():
    """Unused invocation_id XCom must not be queried; failure on another key must not abort extracting job_id."""
    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_run"
    mock_ti.map_index = None
    pulled_keys = []

    def mock_xcom(task_ids=None, key=None, **kw):
        pulled_keys.append(key)
        if key == "bigquery_job_id":
            raise RuntimeError("Database / XCom serialization error")
        if key == "job_id":
            return "bqux_job_success_456"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom
    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunOperator"
    mock_ti.task = mock_task

    meta = extract_dbt_metadata(mock_ti, mock_task)
    assert meta is not None
    assert meta["job_id"] == "bqux_job_success_456"
    assert "invocation_id" not in pulled_keys
    assert "invocation_id" not in meta


def test_dbt_model_truncation_when_exceeding_256_chars():
    """dbt_model longer than 256 characters truncates cleanly to <= 256."""
    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_large_model_task"
    mock_ti.map_index = None
    mock_ti.xcom_pull.return_value = "bqux_job_789"

    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunOperator"
    # Create models list > 256 characters
    mock_task.models = ["very_long_model_name_" + str(i) for i in range(20)]
    mock_ti.task = mock_task

    meta = extract_dbt_metadata(mock_ti, mock_task)
    assert meta is not None
    assert "dbt_model" in meta
    assert len(meta["dbt_model"]) <= 256
    assert meta["dbt_model"].endswith("...")


# ===========================================================================
# 4. agent/extractors/strategies/containers.py fixes
# ===========================================================================

class _MockK8sEnvVar:
    def __init__(self, name, value):
        self.name = name
        self.value = value


def test_containers_inspects_env_var_name_and_value_objects():
    mock_task = MagicMock()
    mock_task.operator_name = "KubernetesPodOperator"
    mock_task.cmds = ["python", "main.py"]
    mock_task.image = "python:3.11"
    mock_task.env_vars = [
        _MockK8sEnvVar(name="DBT_PROFILES_DIR", value="/opt/dbt"),
    ]

    assert _has_bq_or_dbt_hint(mock_task, "kubernetespodoperator", task_id="run_pod") is True


def test_containers_checks_identifiers_even_when_concrete_texts_exist():
    mock_task = MagicMock()
    mock_task.operator_name = "DockerOperator"
    mock_task.cmds = ["echo", "hello"]
    mock_task.image = "ubuntu:22.04"
    # task_id has dbt hint, even though image/cmds have no BQ/dbt hints
    assert _has_bq_or_dbt_hint(mock_task, "dockeroperator", task_id="dbt_daily_transform") is True


def test_containers_does_not_false_positive_on_subquery():
    mock_task = MagicMock()
    mock_task.operator_name = "DockerOperator"
    mock_task.cmds = ["run_subquery", "--table", "orders"]
    mock_task.image = "postgres:15"

    assert _has_bq_or_dbt_hint(mock_task, "dockeroperator", task_id="postgres_subquery_task") is False


def test_containers_postgresql_container_not_false_positive():
    """A postgresql container (even mentioning sql) does not false-positive as a BQ scan candidate."""
    mock_task = MagicMock()
    mock_task.operator_name = "DockerOperator"
    mock_task.cmds = ["psql", "-c", "SELECT 1 FROM my_table;"]
    mock_task.image = "postgres:16"

    assert _has_bq_or_dbt_hint(mock_task, "dockeroperator", task_id="run_postgres_query") is False


def test_generic_operator_op_kwargs_with_bq_hint():
    """Generic operator with op_kwargs={'warehouse': 'bq'} matches hint and returns True."""
    mock_task = MagicMock()
    mock_task.operator_name = "PythonOperator"
    mock_task.op_kwargs = {"warehouse": "bq"}

    assert _has_bq_or_dbt_hint(mock_task, "pythonoperator", task_id="run_export") is True


# ===========================================================================
# 5. agent/extractors/__init__.py and boundary.py fixes
# ===========================================================================

def test_extract_job_metadata_decorated_with_never_crash():
    mock_ti = MagicMock()
    # Malformed task that raises unhandled exception on getattr
    class BrokenTask:
        @property
        def operator_name(self):
            raise RuntimeError("Fatal attribute access error")

    mock_ti.task = BrokenTask()
    # Must return None cleanly and never raise
    assert extract_job_metadata(mock_ti) is None


def test_boundary_never_crash_handles_adversarial_callable():
    class AdversarialCallable:
        @property
        def __name__(self):
            raise ValueError("Corrupted __name__")

        def __call__(self, *args, **kwargs):
            raise RuntimeError("Boom!")

    wrapped = never_crash_pipeline(default_return="fallback")(AdversarialCallable())
    res = wrapped()
    assert res == "fallback"


def test_extract_job_metadata_conn_id_with_bq_prefix():
    mock_ti = MagicMock()
    mock_ti.task_id = "run_sql_query"
    mock_ti.xcom_pull.return_value = "bqux_job_sql_789"

    mock_task = MagicMock()
    mock_task.operator_name = "SQLExecuteQueryOperator"
    mock_task.conn_id = "bq_default"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert meta["job_id"] == "bqux_job_sql_789"


def test_extract_job_metadata_standard_bq_op_skips_dbt_xcom_pulls():
    mock_ti = MagicMock()
    mock_ti.task_id = "standard_bq_insert"
    mock_ti.xcom_pull.return_value = None  # Falls back to scan

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_task.configuration = {}
    mock_ti.task = mock_task

    with patch("dagtab_agent.extractors.extract_dbt_metadata") as mock_dbt:
        meta = extract_job_metadata(mock_ti)
        assert meta is not None
        assert meta["provider"] == "gcp_bigquery_scan"
        mock_dbt.assert_not_called()


# ===========================================================================
# 6. agent/client.py & listener.py fixes
# ===========================================================================

def _parse_post_body(json_arg=None, data=None):
    if json_arg is not None:
        return json_arg
    if isinstance(data, (bytes, bytearray)):
        return json.loads(data.decode("utf-8"))
    if isinstance(data, str):
        return json.loads(data)
    return None


def test_send_batch_async_does_not_fallback_to_sequential_on_422():
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data), "allow_redirects": kwargs.get("allow_redirects")})
        mock_resp = MagicMock()
        mock_resp.status_code = 422
        mock_resp.text = "Unprocessable Entity"
        return mock_resp

    mock_sess = MagicMock()
    mock_sess.post.side_effect = mock_post

    payloads = [
        {"dag_id": "dag1", "task_id": "t1"},
        {"dag_id": "dag1", "task_id": "t2"},
    ]

    _send_batch_async(payloads, api_key="k", api_url="http://test/ingest", session=mock_sess)

    # Must only make 1 call to /batch and NOT fall back to 2 sequential calls!
    assert len(posted_calls) == 1
    assert posted_calls[0]["url"] == "http://test/ingest/batch"
    assert posted_calls[0]["allow_redirects"] is False


def test_send_batch_async_chunks_over_100_payloads():
    """len(payloads) = 150 dispatches 2 chunked POSTs (100 + 50) to /ingest/batch."""
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data)})
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = '{"status":"ok"}'
        return mock_resp

    mock_sess = MagicMock()
    mock_sess.post.side_effect = mock_post

    payloads = [{"dag_id": f"dag_{i}", "task_id": f"task_{i}"} for i in range(150)]

    _send_batch_async(payloads, api_key="test-key", api_url="http://test/ingest", session=mock_sess)

    assert len(posted_calls) == 2
    assert posted_calls[0]["url"] == "http://test/ingest/batch"
    assert len(posted_calls[0]["json"]["events"]) == 100
    assert posted_calls[0]["json"]["events"][0]["dag_id"] == "dag_0"
    assert posted_calls[0]["json"]["events"][99]["dag_id"] == "dag_99"

    assert posted_calls[1]["url"] == "http://test/ingest/batch"
    assert len(posted_calls[1]["json"]["events"]) == 50
    assert posted_calls[1]["json"]["events"][0]["dag_id"] == "dag_100"
    assert posted_calls[1]["json"]["events"][49]["dag_id"] == "dag_149"


def test_diagnose_url_replacement():
    test_cases = [
        ("https://api.dagtab.com/api/v1/ingest", "https://api.dagtab.com/api/v1/diagnose"),
        ("https://api.dagtab.com/api/v1/ingest/", "https://api.dagtab.com/api/v1/diagnose"),
        ("https://api.dagtab.com/api/v1/ingest/batch", "https://api.dagtab.com/api/v1/diagnose"),
        ("https://api.dagtab.com/api/v1/ingest/batch/", "https://api.dagtab.com/api/v1/diagnose"),
    ]
    for url, expected in test_cases:
        res = re.sub(r"/ingest(?:/batch)?/?$", "/diagnose", url.strip())
        assert res == expected


def test_listener_hooks_with_defaults_and_none_args():
    listener = CostAgentListener()
    assert not hasattr(listener, "on_task_instance_running")

    # Call without args
    listener.on_task_instance_success()
    listener.on_task_instance_failed()

    # Call with None
    listener.on_task_instance_success(None, None)
    listener.on_task_instance_failed(None, None)


# ===========================================================================
# 7. Gap 4 A-01..A-08 regression tests
# ===========================================================================

def test_listener_hookimpl_preserves_explicit_argspec_for_pluggy_pre_1_3():
    """@hookimpl methods must preserve explicit parameter names for pluggy < 1.3.0 inspect.getfullargspec."""
    for method_name in (
        "on_task_instance_success",
        "on_task_instance_failed",
    ):
        method = getattr(CostAgentListener, method_name)
        spec = inspect.getfullargspec(method)
        assert spec.args == ["self", "previous_state", "task_instance"]
        assert spec.varkw == "kwargs"


def test_listener_failed_hook_passes_is_failed_true_even_when_ti_state_unset():
    ti = MagicMock()
    ti.dag_id = "dag_fail"
    ti.task_id = "bq_fail_no_state"
    ti.state = "running"
    ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.end_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.xcom_pull.return_value = None

    task = MagicMock()
    task.operator_name = "BigQueryInsertJobOperator"
    task.configuration = None
    task.sql = None
    task.job_id = None
    ti.task = task

    with patch("dagtab_agent.listener.send_event") as mock_send:
        CostAgentListener().on_task_instance_failed("running", ti)

    mock_send.assert_called_once()
    sent_meta = mock_send.call_args[0][0]["cloud_metadata"]
    assert sent_meta["provider"] == "gcp_bigquery_scan"
    assert sent_meta.get("allow_unlabeled") is not True


def test_taskflow_non_bq_does_not_exfiltrate_xcom_values():
    """Unrelated @task return values (UUIDs, job*/bq* strings) must never be pulled or emitted."""
    for return_val in (
        "c56a4180-65aa-42ec-a945-5fd21dec0538",
        "job_internal_secret",
        "bqux_user_token",
    ):
        ti = MagicMock()
        ti.task_id = "generate_order_uuid"
        ti.xcom_pull.return_value = return_val

        task = MagicMock()
        task.operator_name = "@task"
        task.doc = "Generates an order UUID for downstream API."
        task.sql = None
        ti.task = task

        assert extract_job_metadata(ti) is None
        ti.xcom_pull.assert_not_called()


def test_looks_like_job_id_rejects_broad_job_bq_prefixes_and_accepts_bqjob():
    assert _looks_like_job_id("jobtitle") is False
    assert _looks_like_job_id("jobs_table") is False
    assert _looks_like_job_id("bq_table") is False
    assert _looks_like_job_id("bq12345") is False
    assert _looks_like_job_id("bqjob_r12345") is True
    assert _looks_like_job_id("bquxjob_abc") is True


def test_bash_and_container_stdout_return_value_does_not_hijack_scan():
    """BashOperator / container return_value stdout must NOT become gcp_bigquery job_id."""
    for op_name, extra in (
        ("BashOperator", {"bash_command": "dbt run --select stg_orders"}),
        ("KubernetesPodOperator", {"cmds": ["dbt", "run"], "image": "dbt:1.8"}),
    ):
        ti = MagicMock()
        ti.task_id = "run_dbt"
        ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
        ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
        ti.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: (
            "dbt_stdout_uuid_1234" if key == "return_value" else None
        )

        task = MagicMock()
        task.operator_name = op_name
        task.job_id = None
        task.bigquery_job_id = None
        for k, v in extra.items():
            setattr(task, k, v)
        ti.task = task

        meta = extract_job_metadata(ti)
        assert meta is not None
        assert meta["provider"] == "gcp_bigquery_scan"
        assert meta["scan_mode"] is True
        assert "job_id" not in meta


def test_direct_job_id_from_dbt_omits_allow_unlabeled_and_skips_principal():
    """When dbt metadata yields a direct job_id, provider=gcp_bigquery omits allow_unlabeled and skips principal."""
    ti = MagicMock()
    ti.task_id = "bq_dbt_hybrid"
    ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    ti.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: None

    task = MagicMock()
    task.operator_name = "DbtRunOperator"
    task.bigquery_job_id = "bquxjob_explicit_1"
    task.impersonation_chain = ["sa@proj.iam.gserviceaccount.com"]
    ti.task = task

    with patch("dagtab_agent.extractors._resolve_principal") as mock_principal:
        meta = extract_job_metadata(ti)

    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert meta["job_id"] == "bquxjob_explicit_1"
    assert "allow_unlabeled" not in meta
    mock_principal.assert_not_called()


def test_task_end_clamped_when_before_task_start():
    start = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    end = datetime(2026, 6, 20, 10, 4, 50, tzinfo=timezone.utc)

    ti = MagicMock()
    ti.task_id = "dbt_skew"
    ti.start_date = start
    ti.end_date = end
    task = MagicMock()
    task.operator_name = "BashOperator"
    task.bash_command = "dbt run"
    ti.task = task

    meta = extract_job_metadata(ti)
    assert meta is not None
    assert meta["task_start"] == start.isoformat()
    assert meta["task_end"] == start.isoformat()

    # String start_date with earlier end_date
    ti_str = MagicMock()
    ti_str.task_id = "dbt_skew_str"
    ti_str.start_date = "2026-06-20T10:05:00Z"
    ti_str.end_date = end
    ti_str.task = task
    meta_str = extract_job_metadata(ti_str)
    assert meta_str is not None
    assert datetime.fromisoformat(meta_str["task_end"]) >= datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)


def test_send_batch_async_splits_by_48kb_and_emits_oversized_single_item():
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data), "allow_redirects": kwargs.get("allow_redirects")})
        resp = MagicMock()
        resp.status_code = 200
        resp.text = '{"status":"ok"}'
        return resp

    mock_sess = MagicMock()
    mock_sess.post.side_effect = mock_post

    # 3 payloads of 20 KB each (total > 48 KB despite count=3 <= 100)
    p20 = {"dag_id": "d", "blob": "x" * 20_000}
    _send_batch_async([dict(p20), dict(p20), dict(p20)], api_key="k", api_url="http://test/ingest", session=mock_sess)
    assert len(posted_calls) == 2
    assert len(posted_calls[0]["json"]["events"]) == 2
    assert len(posted_calls[1]["json"]["events"]) == 1
    assert all(len(json.dumps(c["json"]).encode("utf-8")) <= 48_000 for c in posted_calls)
    assert all(c["allow_redirects"] is False for c in posted_calls)

    # Single payload > 48 KB must emit alone as a 1-item chunk without infinite loop
    posted_calls.clear()
    p50 = {"dag_id": "d", "blob": "y" * 50_000}
    p_small = {"dag_id": "d", "blob": "ok"}
    _send_batch_async([p50, p_small], api_key="k", api_url="http://test/ingest", session=mock_sess)
    assert len(posted_calls) == 2
    assert len(posted_calls[0]["json"]["events"]) == 1
    assert len(posted_calls[1]["json"]["events"]) == 1


def test_client_url_normalization_and_whitespace_stripping(monkeypatch):
    monkeypatch.delenv("EXPLAIN_IO_API_URL", raising=False)
    monkeypatch.setenv("EXPLAIN_IO_BACKEND_URL", "https://api.dagtab.com/api/v1/ingest/")
    monkeypatch.setenv("EXPLAIN_IO_API_KEY", "k")
    _, _, api_url, _ = _get_config()
    assert api_url == "https://api.dagtab.com/api/v1/ingest"

    assert _get_single_api_url("https://api.dagtab.com/api/v1/ingest/batch") == "https://api.dagtab.com/api/v1/ingest"
    assert _get_single_api_url("https://api.dagtab.com/api/v1/ingest/batch/") == "https://api.dagtab.com/api/v1/ingest"

    posted = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted.append((url, headers, kwargs.get("allow_redirects")))
        resp = MagicMock()
        resp.status_code = 200
        resp.text = "ok"
        return resp

    with patch("requests.Session.post", side_effect=mock_post):
        t = send_events_batch(
            [{"dag_id": "d1"}],
            api_key="  exp_trimmed \n",
            api_url=" http://mock-api/api/v1/ingest/batch/ ",
        )
        assert t is not None
        t.join(timeout=2.0)

    assert posted == [
        ("http://mock-api/api/v1/ingest", {"Authorization": "Bearer exp_trimmed", "Content-Type": "application/json"}, False)
    ]

    posted.clear()
    with patch("requests.post", side_effect=mock_post):
        _send_async({"dag_id": "d1"}, "  k_trim \n", "http://mock-api/api/v1/ingest/batch/")
    assert posted[0][0] == "http://mock-api/api/v1/ingest"
    assert posted[0][1]["Authorization"] == "Bearer k_trim"
    assert posted[0][2] is False


def test_principal_prefers_extra_dejson_and_gac_file_without_get_credentials(tmp_path, monkeypatch):
    import sys

    # 1. Connection extra_dejson keyfile_dict avoids get_credentials()
    mock_conn = MagicMock()
    mock_conn.extra_dejson = {"keyfile_dict": {"client_email": "conn-sa@proj.iam.gserviceaccount.com"}}
    mock_hook = MagicMock()
    mock_hook.get_connection.return_value = mock_conn
    mock_mod = MagicMock()
    mock_mod.GoogleBaseHook = MagicMock(return_value=mock_hook)
    monkeypatch.setitem(sys.modules, "airflow.providers.google.common.hooks.base_google", mock_mod)

    task = MagicMock()
    task.impersonation_chain = None
    task.service_account_email = None
    task.principal_email = None
    task.gcp_conn_id = "google_cloud_default"

    assert _resolve_principal(task) == "conn-sa@proj.iam.gserviceaccount.com"
    mock_hook.get_credentials.assert_not_called()

    # 2. Empty dict extra_dejson still does NOT call unbounded get_credentials(); falls back to GAC file
    mock_conn.extra_dejson = {}
    gac_file = tmp_path / "sa.json"
    gac_file.write_text(json.dumps({"client_email": "gac-sa@proj.iam.gserviceaccount.com"}), encoding="utf-8")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(gac_file))

    assert _resolve_principal(task) == "gac-sa@proj.iam.gserviceaccount.com"
    mock_hook.get_credentials.assert_not_called()

    # 3. GCE metadata server queried with 0.3s timeout
    from dagtab_agent.extractors import principal as principal_mod

    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    principal_mod._reset_principal_cache()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.text = "wi-sa@proj.iam.gserviceaccount.com"
    try:
        with patch("requests.get", return_value=mock_resp) as mock_get:
            assert _resolve_principal(task) == "wi-sa@proj.iam.gserviceaccount.com"
            assert mock_get.call_args[1]["timeout"] == 0.3
            mock_hook.get_credentials.assert_not_called()
    finally:
        principal_mod._reset_principal_cache()


def test_listener_skips_empty_dag_id_clamps_fields_and_splits_mixed_fanout():
    listener = CostAgentListener()
    for bad_dag in (None, "", "   "):
        ti_bad = MagicMock()
        ti_bad.dag_id = bad_dag
        ti_bad.task_id = "t1"
        with patch("dagtab_agent.listener.extract_job_metadata", return_value={"provider": "gcp_bigquery", "job_id": "job_1"}), \
             patch("dagtab_agent.listener.send_event") as mock_send:
            listener.on_task_instance_success(None, ti_bad)
            mock_send.assert_not_called()

    # Clamping + mixed fanout per-job project/location
    ti = MagicMock()
    ti.dag_id = "d" * 300
    ti.task_id = "t" * 300
    ti.run_id = "r" * 300
    ti.map_index = -1
    ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.xcom_pull.return_value = ["proj-a:US.job_1", "proj-b:EU.job_2"]

    task = MagicMock()
    task.operator_name = "BigQueryInsertJobOperator"
    task.project_id = None
    task.location = None
    task.configuration = {}
    ti.task = task

    with patch("dagtab_agent.listener.send_events_batch") as mock_batch:
        _handle_task_completion(ti, "on_task_instance_success")

    mock_batch.assert_called_once()
    payloads = mock_batch.call_args[0][0]
    assert len(payloads) == 2
    assert len(payloads[0]["dag_id"]) == 256
    assert len(payloads[0]["task_id"]) == 256
    assert len(payloads[0]["run_id"]) == 256
    assert payloads[0]["cloud_metadata"]["project_id"] == "proj-a"
    assert payloads[0]["cloud_metadata"]["location"] == "US"
    assert payloads[0]["cloud_metadata"]["job_id"] == "job_1"
    assert payloads[1]["cloud_metadata"]["project_id"] == "proj-b"
    assert payloads[1]["cloud_metadata"]["location"] == "EU"
    assert payloads[1]["cloud_metadata"]["job_id"] == "job_2"


def test_bigquery_airflow3_operator_name_and_dedup_before_slice_50():
    ti = MagicMock()
    ti.task_id = "af3_fanout"
    ti.task = None
    ti.operator = None
    ti.operator_name = "BigQueryInsertJobOperator"
    ti.xcom_pull.return_value = ["job_dup"] * 60 + [f"job_{i}" for i in range(1, 55)]

    meta = extract_job_metadata(ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert len(meta["job_ids"]) == 50
    assert meta["job_ids"][0] == "job_dup"
    assert meta["job_ids"][49] == "job_49"


def test_containers_word_boundary_and_bq_cli_and_dbt_flags():
    # Must NOT match --dbtable or mongodbtool
    for cmds in (["spark-submit", "--dbtable", "orders"], ["/opt/mongodbtool", "--sync"]):
        t = MagicMock()
        t.operator_name = "KubernetesPodOperator"
        t.cmds = cmds
        t.image = "python:3.11"
        t.env_vars = {}
        assert _has_bq_or_dbt_hint(t, "kubernetespodoperator", task_id="sync_mongo") is False

    # Must match /usr/bin/bq and bq: image
    t_bq_cmd = MagicMock()
    t_bq_cmd.operator_name = "DockerOperator"
    t_bq_cmd.cmds = ["/usr/bin/bq", "query", "SELECT 1"]
    t_bq_cmd.image = "ubuntu:22.04"
    assert _has_bq_or_dbt_hint(t_bq_cmd, "dockeroperator", task_id="run_cli") is True

    t_bq_img = MagicMock()
    t_bq_img.operator_name = "DockerOperator"
    t_bq_img.cmds = ["echo", "run"]
    t_bq_img.image = "gcr.io/my-proj/bq:latest"
    assert _has_bq_or_dbt_hint(t_bq_img, "dockeroperator", task_id="run_img") is True

    # dbt.py _clean_str + select / dbt_cmd_flags
    ti_dbt = MagicMock()
    ti_dbt.task_id = "cosmos_task"
    ti_dbt.xcom_pull.return_value = None
    t_dbt = MagicMock()
    t_dbt.operator_name = "DbtRunLocalOperator"
    t_dbt.model_name = "{{ params.model }}"
    t_dbt.models = None
    t_dbt.select = None
    t_dbt.dbt_model = None
    t_dbt.dbt_cmd_flags = ["--select", "stg_payments", "--full-refresh"]
    ti_dbt.task = t_dbt

    dbt_meta = extract_dbt_metadata(ti_dbt, t_dbt)
    assert dbt_meta is not None
    assert dbt_meta["dbt_model"] == "stg_payments"
    assert "model_name" not in dbt_meta

    # NON_QUERY_BQ_OPERATORS additions
    for op in (
        "BigQueryCreateTableOperator",
        "BigQueryCreateExternalTableOperator",
        "BigQueryGetDatasetTablesOperator",
        "BigQueryGetDataOperator",
    ):
        ti_nq = MagicMock()
        ti_nq.operator = op
        ti_nq.task = None
        assert extract_job_metadata(ti_nq) is None


# ===========================================================================
# 8. Day-1 Reliability Patch regression tests
# ===========================================================================

def test_gce_metadata_probe_is_cached_on_failure(monkeypatch):
    """Non-GCP environments must incur at most 1 GCE metadata probe per process (cached on miss)."""
    import requests
    from dagtab_agent.extractors import principal as principal_mod

    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("GCE_METADATA_HOST", "metadata.test.internal")
    principal_mod._reset_principal_cache()

    task = MagicMock()
    task.impersonation_chain = None
    task.service_account_email = None
    task.principal_email = None
    task.gcp_conn_id = "google_cloud_default"

    try:
        with patch("requests.get", side_effect=requests.exceptions.ConnectionError("unreachable")) as mock_get:
            assert _resolve_principal(task) is None
            assert _resolve_principal(task) is None
            assert mock_get.call_count == 1
    finally:
        principal_mod._reset_principal_cache()


def test_hook_get_credentials_fallback_respects_semaphore_cap(monkeypatch):
    """Exhausting _CREDENTIAL_THREAD_SEMAPHORE must prevent spawning uncapped credential threads."""
    import sys
    import threading
    from dagtab_agent.extractors import principal as principal_mod

    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.setenv("GCE_METADATA_HOST", "metadata.semtest.internal")
    principal_mod._reset_principal_cache()

    mock_conn = MagicMock()
    mock_conn.extra_dejson = None  # Force got_connection_extra_dict=False so fallback branch is reached
    mock_hook = MagicMock()
    mock_hook.get_connection.return_value = mock_conn
    mock_hook.get_credentials.return_value = MagicMock(service_account_email="fallback@proj.iam.gserviceaccount.com")
    mock_mod = MagicMock()
    mock_mod.GoogleBaseHook = MagicMock(return_value=mock_hook)
    monkeypatch.setitem(sys.modules, "airflow.providers.google.common.hooks.base_google", mock_mod)

    task = MagicMock()
    task.impersonation_chain = None
    task.service_account_email = None
    task.principal_email = None
    task.gcp_conn_id = "google_cloud_default"

    # Exhaust all 4 permits of _CREDENTIAL_THREAD_SEMAPHORE
    acquired = 0
    try:
        while principal_mod._CREDENTIAL_THREAD_SEMAPHORE.acquire(blocking=False):
            acquired += 1
        assert acquired == 4

        with patch.object(principal_mod, "_probe_gce_metadata_email", return_value=None), \
             patch.object(threading, "Thread", wraps=threading.Thread) as mock_thread:
            assert _resolve_principal(task) is None
            # Only the bounded get_connection probe thread should be spawned;
            # exhausted _CREDENTIAL_THREAD_SEMAPHORE must block the credential thread.
            assert mock_thread.call_count == 1
            mock_hook.get_credentials.assert_not_called()
    finally:
        for _ in range(acquired):
            principal_mod._CREDENTIAL_THREAD_SEMAPHORE.release()
        principal_mod._reset_principal_cache()


def test_post_json_safe_handles_non_json_types_and_logs_3xx():
    """_post_json_safe must serialize non-JSON types via default=str and log 3xx redirects."""
    from dagtab_agent.client import _post_json_safe

    captured = []

    def fake_post(url, data=None, headers=None, timeout=None, allow_redirects=None):
        captured.append({
            "url": url,
            "data": data,
            "headers": headers,
            "timeout": timeout,
            "allow_redirects": allow_redirects,
        })
        resp = MagicMock()
        resp.status_code = 200
        resp.text = "ok"
        resp.headers = {}
        return resp

    ts = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    resp = _post_json_safe(
        fake_post,
        "https://api.dagtab.com/api/v1/ingest",
        {"ts": ts, "dag_id": "d1"},
        {"Authorization": "Bearer k", "Content-Type": "application/json"},
        (1.0, 1.2),
    )
    assert resp is not None
    assert len(captured) == 1
    assert isinstance(captured[0]["data"], bytes)
    parsed = json.loads(captured[0]["data"].decode("utf-8"))
    assert parsed["ts"] == str(ts)
    assert captured[0]["headers"]["Content-Type"] == "application/json"
    assert captured[0]["allow_redirects"] is False

    # 301 / 302 redirect responses must trigger _safe_agent_log
    for redirect_code in (301, 302):
        def fake_redirect_post(url, data=None, headers=None, timeout=None, allow_redirects=None, _code=redirect_code):
            r = MagicMock()
            r.status_code = _code
            r.text = "Moved"
            r.headers = {"Location": "https://other.example/ingest"}
            return r

        with patch("dagtab_agent.client._safe_agent_log") as mock_log:
            r = _post_json_safe(
                fake_redirect_post,
                "https://api.dagtab.com/api/v1/ingest",
                {"dag_id": "d1"},
                {"Content-Type": "application/json"},
                (1.0, 1.2),
            )
            assert r is not None
            assert r.status_code == redirect_code
            mock_log.assert_called_once()
            assert str(redirect_code) in mock_log.call_args[0][0]


# ===========================================================================
# 9. Launch-readiness hardening: BranchSQL, 24h scan clamp, metadata strip,
#    post-split job_id clamp, and diagnose() redirect safety
# ===========================================================================

def _make_ti(task=None, xcom=None, start_date=None, end_date=None, task_id="test_task", dag_id="test_dag", state=None):
    xcom_map = dict(xcom or {})

    def _xcom_pull(task_ids=None, key=None, **kwargs):
        return xcom_map.get(key)

    return SimpleNamespace(
        task=task,
        task_id=task_id,
        dag_id=dag_id,
        start_date=start_date,
        end_date=end_date,
        state=state,
        xcom_pull=_xcom_pull,
    )


def test_branch_sql_operator_with_bq_conn_is_not_skipped():
    task = SimpleNamespace(operator_name="BranchSQLOperator", conn_id="google_cloud_default", sql="SELECT 1")
    ti = _make_ti(task=task, xcom={"job_id": "bqjob_branch_1"})
    meta = extract_job_metadata(ti, task=task)
    assert meta is not None and meta["job_id"] == "bqjob_branch_1"

    bq_branch = SimpleNamespace(operator_name="BigQueryBranchOperator")
    ti_bq = _make_ti(task=bq_branch, xcom={"job_id": "bqjob_branch_2"})
    meta_bq = extract_job_metadata(ti_bq, task=bq_branch)
    assert meta_bq is not None and meta_bq["job_id"] == "bqjob_branch_2"

    for skipped_op in ("BranchPythonOperator", "BranchDateTimeOperator"):
        skipped_task = SimpleNamespace(operator_name=skipped_op)
        ti_skip = _make_ti(task=skipped_task, xcom={"job_id": "bqjob_should_skip"})
        assert extract_job_metadata(ti_skip, task=skipped_task) is None


def test_scan_window_clamped_to_24_hours():
    end = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    start = end - timedelta(hours=30)
    task = SimpleNamespace(operator_name="DbtRunOperator")
    ti = _make_ti(task=task, start_date=start, end_date=end)
    meta = extract_job_metadata(ti, task=task)
    assert meta is not None
    assert datetime.fromisoformat(meta["task_end"]) - datetime.fromisoformat(meta["task_start"]) <= timedelta(hours=24)
    assert datetime.fromisoformat(meta["task_start"]) == end - timedelta(hours=24)

    # Failed BQ execution task with 30h window still gets clamped to 24h and keeps parsed_start in sync
    bq_task = SimpleNamespace(operator_name="BigQueryInsertJobOperator", configuration={"query": {"query": "SELECT 1"}})
    ti_failed = _make_ti(task=bq_task, start_date=start, end_date=end, state="failed")
    meta_failed = extract_job_metadata(ti_failed, task=bq_task, is_failed=True)
    assert meta_failed is not None
    assert datetime.fromisoformat(meta_failed["task_end"]) - datetime.fromisoformat(meta_failed["task_start"]) == timedelta(hours=24)
    assert meta_failed.get("allow_unlabeled") is True


def test_sanitize_strips_fields_and_listener_clamps_unqualified_job_id_post_split(monkeypatch):
    from dagtab_agent.listener import _sanitize_cloud_metadata

    cleaned = _sanitize_cloud_metadata({"project_id": "  my-proj  ", "location": "  EU  ", "dbt_model": "   "})
    assert cleaned["project_id"] == "my-proj" and cleaned["location"] == "EU"
    assert "dbt_model" not in cleaned

    # Verify qualified job_id with 1024-char short ID (> 1024 total) is NOT truncated before splitting,
    # and unqualified job_id > 1024 chars is clamped to 1024 after _resolve_qualified_job_id / _split_qualified_job_id
    sent = []
    monkeypatch.setattr("dagtab_agent.listener.send_event", lambda p: sent.append(p) or None)
    monkeypatch.setattr(
        "dagtab_agent.listener.extract_job_metadata",
        lambda ti, **kw: {"provider": "gcp_bigquery", "job_id": "my-proj:US." + "a" * 1024},
    )
    _handle_task_completion(SimpleNamespace(dag_id="d", task_id="t", start_date=None))
    assert sent[0]["cloud_metadata"]["project_id"] == "my-proj"
    assert sent[0]["cloud_metadata"]["location"] == "US"
    assert len(sent[0]["cloud_metadata"]["job_id"]) == 1024

    # Unqualified > 1024 single job_id clamped to 1024
    sent.clear()
    monkeypatch.setattr(
        "dagtab_agent.listener.extract_job_metadata",
        lambda ti, **kw: {"provider": "gcp_bigquery", "job_id": "b" * 1200},
    )
    _handle_task_completion(SimpleNamespace(dag_id="d", task_id="t", start_date=None))
    assert len(sent[0]["cloud_metadata"]["job_id"]) == 1024

    # Fanout job_ids: qualified 1024-char short ID preserved, unqualified > 1024 clamped to 1024
    batched = []
    monkeypatch.setattr("dagtab_agent.listener.send_events_batch", lambda ps: batched.append(ps) or None)
    monkeypatch.setattr(
        "dagtab_agent.listener.extract_job_metadata",
        lambda ti, **kw: {
            "provider": "gcp_bigquery",
            "job_ids": ["my-proj:US." + "c" * 1024, "d" * 1200],
        },
    )
    _handle_task_completion(SimpleNamespace(dag_id="d", task_id="t", start_date=None))
    assert len(batched) == 1 and len(batched[0]) == 2
    assert batched[0][0]["cloud_metadata"]["project_id"] == "my-proj"
    assert len(batched[0][0]["cloud_metadata"]["job_id"]) == 1024
    assert len(batched[0][1]["cloud_metadata"]["job_id"]) == 1024


def test_diagnose_passes_allow_redirects_false(monkeypatch, capsys):
    captured = {}

    def fake_get(url, **kwargs):
        captured.update(kwargs)
        return SimpleNamespace(status_code=200, text="ok", headers={})

    monkeypatch.setenv("DAGTAB_API_KEY", "exp_test_1234567890")
    monkeypatch.setattr("dagtab_agent.client.requests.get", fake_get)
    diagnose()
    assert captured.get("allow_redirects") is False

    # Verify 3xx redirect prints a clear warning
    def fake_redirect_get(url, **kwargs):
        return SimpleNamespace(status_code=302, text="Found", headers={"Location": "https://other.example/diagnose"})

    monkeypatch.setattr("dagtab_agent.client.requests.get", fake_redirect_get)
    diagnose()
    out = capsys.readouterr().out
    assert "redirect" in out.lower()
    assert "https://other.example/diagnose" in out


# ===========================================================================
# 10. Task 7: Airflow 3.0 thread safety, principal email validation,
#     has_dbt_hint, non-tautological is_exec, and failed generic scan pruning
# ===========================================================================

def test_principal_skips_daemon_thread_hook_under_airflow3_task_sdk(tmp_path, monkeypatch):
    """Under Airflow 3 Task SDK (airflow.sdk loaded), skip daemon-thread hook probes and resolve GAC/GCE directly."""
    import sys
    import threading
    from dagtab_agent.extractors import principal as principal_mod

    gac_file = tmp_path / "af3-sa.json"
    gac_file.write_text(json.dumps({"client_email": "af3-gac@proj.iam.gserviceaccount.com"}), encoding="utf-8")

    mock_google_mod = MagicMock()
    mock_base_mod = MagicMock()
    monkeypatch.setitem(sys.modules, "airflow.sdk", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "airflow.providers.google.common.hooks.base_google", mock_google_mod)
    monkeypatch.setitem(sys.modules, "airflow.hooks.base", mock_base_mod)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(gac_file))
    principal_mod._reset_principal_cache()

    task = SimpleNamespace(
        impersonation_chain=None,
        service_account_email=None,
        principal_email=None,
        gcp_conn_id="google_cloud_default",
    )

    try:
        with patch.object(threading, "Thread", wraps=threading.Thread) as mock_thread:
            assert _resolve_principal(task) == "af3-gac@proj.iam.gserviceaccount.com"
            mock_thread.assert_not_called()
            mock_google_mod.GoogleBaseHook.assert_not_called()
            mock_base_mod.BaseHook.get_connection.assert_not_called()

        # Without GAC, still skips hooks and falls through to GCE metadata
        monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
        principal_mod._reset_principal_cache()
        mock_resp = MagicMock(status_code=200, text="af3-gce@proj.iam.gserviceaccount.com")
        with patch("requests.get", return_value=mock_resp):
            assert _resolve_principal(task) == "af3-gce@proj.iam.gserviceaccount.com"
            mock_google_mod.GoogleBaseHook.assert_not_called()
            mock_base_mod.BaseHook.get_connection.assert_not_called()
    finally:
        principal_mod._reset_principal_cache()


def test_valid_email_rejects_connection_uri():
    """_valid_email must reject connection URIs and malformed addresses while accepting valid emails."""
    from dagtab_agent.extractors.principal import _valid_email

    assert _valid_email("user:pass@host") is None
    assert _valid_email("user:pass@host.example.com") is None
    assert _valid_email("user@localhost") is None
    assert _valid_email("bad email@example.com") is None
    assert _valid_email("sa@proj.iam.gserviceaccount.com") == "sa@proj.iam.gserviceaccount.com"


def test_has_dbt_hint_false_for_plain_bq_bash_operator(monkeypatch):
    """Pure BashOperator(bash_command='bq query ...') must not invoke extract_dbt_metadata or pull bigquery_job_id."""
    pulled_keys = []

    def _xcom_pull(task_ids=None, key=None, **kwargs):
        pulled_keys.append(key)
        return None

    task = SimpleNamespace(operator_name="BashOperator", bash_command="bq query --use_legacy_sql=false 'SELECT 1'")
    ti = SimpleNamespace(
        task=task,
        task_id="run_bq_cli",
        dag_id="etl_dag",
        state="success",
        start_date=datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 12, 13, 10, 5, tzinfo=timezone.utc),
        xcom_pull=_xcom_pull,
    )
    monkeypatch.setattr("dagtab_agent.extractors._resolve_principal", lambda t: "cli@proj.iam.gserviceaccount.com")

    with patch("dagtab_agent.extractors.extract_dbt_metadata") as mock_dbt:
        meta = extract_job_metadata(ti, task=task)

    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta["allow_unlabeled"] is True
    mock_dbt.assert_not_called()
    assert "bigquery_job_id" not in pulled_keys


def test_is_exec_false_for_bigquery_get_table_operator():
    """BigQueryGetTableOperator must not be tautologically treated as a query execution operator."""
    task = SimpleNamespace(operator_name="BigQueryGetTableOperator", project_id="my-proj", location="US")
    ti = _make_ti(
        task=task,
        xcom={},
        start_date=datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 12, 13, 10, 1, tzinfo=timezone.utc),
        state="success",
    )

    meta = extract_job_metadata(ti, task=task)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta.get("allow_unlabeled") is not True


def test_failed_non_dbt_bash_task_without_allow_unlabeled_returns_none():
    """Failed generic scan task that cannot match labeled or unlabeled jobs returns None."""
    task = SimpleNamespace(operator_name="BashOperator", bash_command="bq query --use_legacy_sql=false 'SELECT 1'")
    ti = _make_ti(
        task=task,
        xcom={},
        task_id="run_bq_cli_fail",
        start_date=datetime(2026, 12, 13, 10, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 12, 13, 10, 1, tzinfo=timezone.utc),
        state="failed",
    )

    meta = extract_job_metadata(ti, task=task, is_failed=True)
    assert meta is None


