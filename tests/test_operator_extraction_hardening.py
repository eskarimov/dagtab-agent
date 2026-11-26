from unittest.mock import MagicMock
from dagtab_agent.extractors import extract_job_metadata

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
