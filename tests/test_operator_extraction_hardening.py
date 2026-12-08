import functools
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock
from dagtab_agent.extractors import extract_job_metadata


def _make_ti(
    operator=None,
    task=None,
    xcom=None,
    task_id="test_task",
    state="success",
):
    xcom_store = dict(xcom or {})
    ti = SimpleNamespace(
        operator=operator,
        task=task,
        task_id=task_id,
        state=state,
        start_date=datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc),
        xcom_pull=lambda task_ids=None, key="return_value", map_indexes=None: xcom_store.get(key),
    )
    return ti

def test_sql_execute_query_operator_extracted():
    ti = MagicMock()
    ti.operator = "SQLExecuteQueryOperator"
    ti.task = MagicMock()
    ti.task.conn_id = "google_cloud_default"
    ti.xcom_pull.return_value = "bqux_job_sql_exec"
    
    meta = extract_job_metadata(ti)
    assert meta["job_id"] == "bqux_job_sql_exec"

def test_non_query_bq_operators_do_not_trigger_unlabeled_scan():
    ti = MagicMock()
    ti.operator = "BigQueryDeleteTableOperator"
    ti.task = MagicMock()
    ti.xcom_pull.return_value = None
    
    meta = extract_job_metadata(ti)
    # Non-query DDL should return None / empty metadata instead of scanning
    assert not meta

def test_gke_start_pod_operator_does_not_false_scan():
    ti = MagicMock()
    ti.operator = "GKEStartPodOperator"
    ti.task = MagicMock()
    ti.task.gcp_conn_id = "google_cloud_default"
    ti.task.cmds = ["python", "train_model.py"]
    ti.task.arguments = []
    ti.task.image = "my-ml-image:latest"
    ti.task.env_vars = {}
    ti.xcom_pull.return_value = None
    
    meta = extract_job_metadata(ti)
    assert not meta

def test_container_dbt_operator_triggers_scan():
    from datetime import datetime, timezone
    ti = MagicMock()
    ti.operator = "KubernetesPodOperator"
    ti.start_date = datetime.now(timezone.utc)
    ti.end_date = datetime.now(timezone.utc)
    ti.task = MagicMock()
    ti.task.cmds = ["dbt", "run"]
    ti.task.arguments = []
    ti.task.image = "dbt-image:latest"
    ti.task.env_vars = {}
    ti.xcom_pull.return_value = None
    
    meta = extract_job_metadata(ti)
    assert meta.get("scan_mode") is True


def test_gcs_to_bigquery_and_export_operators_are_not_skipped():
    for op_name in ("GCSToBigQueryOperator", "BigQueryToGCSOperator", "BigQueryToBigQueryOperator"):
        ti = _make_ti(operator=op_name, xcom={"job_id": "bqjob_r123456_0001"})
        meta = extract_job_metadata(ti)
        assert meta is not None and meta["job_id"] == "bqjob_r123456_0001"


def test_python_operator_detects_bigquery_via_co_names_and_extracts_return_value():
    def run_etl():
        from google.cloud import bigquery  # noqa: F401
        return "bqjob_py_0001"
    task = SimpleNamespace(operator_name="PythonOperator", python_callable=run_etl)
    ti = _make_ti(task=task, xcom={"return_value": "bqjob_py_0001"})
    meta = extract_job_metadata(ti, task=task)
    assert meta == {"provider": "gcp_bigquery", "job_id": "bqjob_py_0001", "project_id": None, "location": None}


def test_python_operator_partial_and_wrapped_scan_fallback(monkeypatch):
    monkeypatch.setattr("dagtab_agent.extractors._resolve_principal", lambda t: "py-etl@proj.iam.gserviceaccount.com")

    def inner_fn(table_name):
        client = BigQueryHook()  # noqa: F821
        return client

    @functools.wraps(inner_fn)
    def decorated(table_name):
        return inner_fn(table_name)

    partial_fn = functools.partial(decorated, "orders")
    task = SimpleNamespace(operator_name="PythonOperator", python_callable=partial_fn)
    ti = _make_ti(task=task, xcom={})
    meta = extract_job_metadata(ti, task=task)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta["allow_unlabeled"] is True
    assert meta["principal_email"] == "py-etl@proj.iam.gserviceaccount.com"

    # Failed generic PythonOperator should NOT set allow_unlabeled
    ti_failed = _make_ti(task=task, xcom={}, state="failed")
    meta_failed = extract_job_metadata(ti_failed, task=task)
    assert meta_failed is not None
    assert meta_failed["provider"] == "gcp_bigquery_scan"
    assert "allow_unlabeled" not in meta_failed


def test_bash_bq_sets_allow_unlabeled_but_bash_dbt_does_not(monkeypatch):
    monkeypatch.setattr("dagtab_agent.extractors._resolve_principal", lambda t: "etl@proj.iam.gserviceaccount.com")
    bash_bq = SimpleNamespace(operator_name="BashOperator", bash_command="bq query 'SELECT 1'")
    meta_bq = extract_job_metadata(_make_ti(task=bash_bq, xcom={}), task=bash_bq)
    assert meta_bq["provider"] == "gcp_bigquery_scan"
    assert meta_bq["allow_unlabeled"] is True
    assert meta_bq["principal_email"] == "etl@proj.iam.gserviceaccount.com"

    bash_dbt = SimpleNamespace(operator_name="BashOperator", bash_command="dbt run --select stg_orders")
    meta_dbt = extract_job_metadata(_make_ti(task=bash_dbt, xcom={}), task=bash_dbt)
    assert meta_dbt["provider"] == "gcp_bigquery_scan"
    assert "allow_unlabeled" not in meta_dbt


def test_bash_bq_task_id_with_dbt_command_never_sets_allow_unlabeled(monkeypatch):
    from dagtab_agent.extractors.strategies.containers import _classify_generic_hints

    monkeypatch.setattr("dagtab_agent.extractors._resolve_principal", lambda t: "etl@proj.iam.gserviceaccount.com")
    bash_mixed = SimpleNamespace(
        operator_name="BashOperator",
        task_id="bq_sync",
        bash_command="dbt run --select stg_orders",
    )
    assert _classify_generic_hints(bash_mixed, "bashoperator", task_id="bq_sync") == (True, True)

    meta = extract_job_metadata(_make_ti(task=bash_mixed, task_id="bq_sync", xcom={}), task=bash_mixed)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert "allow_unlabeled" not in meta


def test_extract_bigquery_id_uses_explicit_task_for_fallback_job_id():
    from dagtab_agent.extractors.strategies.bigquery import _extract_bigquery_id

    task = SimpleNamespace(
        operator_name="BigQueryInsertJobOperator",
        project_id="my-proj",
        location="US",
        job_id="bqjob_explicit_001",
    )
    ti = _make_ti(task=None, xcom={})
    meta = _extract_bigquery_id(ti, task=task)
    assert meta == {
        "provider": "gcp_bigquery",
        "job_id": "bqjob_explicit_001",
        "project_id": "my-proj",
        "location": "US",
    }
