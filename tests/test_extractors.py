import sys
from unittest.mock import MagicMock, patch

def test_extract_job_metadata_v2_mock():
    # Mocking TaskInstance for Airflow 2.x
    mock_ti = MagicMock()
    mock_ti.task_id = "test_bq_task"
    mock_ti.xcom_pull.return_value = "job_12345"
    
    mock_task = MagicMock()
    # Airflow 2.x might not have operator_name on task object directly, but often it's on the TI's task
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-project"
    mock_task.location = "EU"
    mock_ti.task = mock_task

    from dagtab_agent.extractors import extract_job_metadata
    
    metadata = extract_job_metadata(mock_ti)
    
    print(f"V2 Metadata: {metadata}")
    assert metadata is not None
    assert metadata["job_id"] == "job_12345"
    assert metadata["project_id"] == "my-project"
    assert metadata["location"] == "EU"

def test_extract_job_metadata_v3_mock():
    # Mocking RuntimeTaskInstance for Airflow 3.x
    mock_ti = MagicMock()
    mock_ti.task_id = "test_bq_task_v3"
    mock_ti.xcom_pull.return_value = "job_v3_6789"
    
    # In Airflow 3, the structure is similar but might use duck-typing
    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-v3-project"
    mock_task.location = "US"
    mock_ti.task = mock_task

    from dagtab_agent.extractors import extract_job_metadata
    
    metadata = extract_job_metadata(mock_ti)
    
    print(f"V3 Metadata: {metadata}")
    assert metadata is not None
    assert metadata["job_id"] == "job_v3_6789"
    assert metadata["project_id"] == "my-v3-project"
    assert metadata["location"] == "US"

def test_extract_job_metadata_non_bq_operator():
    """Non-BigQuery operators should return scan metadata with task time window."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_dbt"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.__class__.__name__ = "BashOperator"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)

    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["task_start"] == "2026-06-20T10:00:00+00:00"
    assert metadata["task_end"] == "2026-06-20T10:05:00+00:00"


def test_extract_job_metadata_non_bq_no_end_date():
    """Non-BQ operator with no end_date should default task_end to current UTC ISO timestamp."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_dbt_incomplete"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = None

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)

    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert isinstance(metadata["task_end"], str) and len(metadata["task_end"]) > 0
    parsed_end = datetime.fromisoformat(metadata["task_end"])
    assert parsed_end.tzinfo is not None



def test_extract_job_metadata_skips_sensors_and_empty_operators():
    """Sensors, empty/dummy operators, and branching should be skipped from scan generation."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    for op_name in [
        "EmptyOperator",
        "DummyOperator",
        "TimeDeltaSensor",
        "FileSensor",
        "BranchPythonOperator",
        "BigQueryTableExistenceSensor",
        "BigQueryTablePartitionExistenceSensor",
    ]:
        mock_ti = MagicMock()
        mock_ti.task_id = f"task_{op_name}"
        mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
        mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

        mock_task = MagicMock()
        mock_task.operator_name = op_name
        mock_ti.task = mock_task

        assert extract_job_metadata(mock_ti) is None


def test_extract_job_metadata_skips_python_operators():
    """Python operators should not trigger scans to avoid scan storms."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    for op_name in ["PythonOperator", "PythonVirtualenvOperator", "_PythonDecoratedOperator"]:
        mock_ti = MagicMock()
        mock_ti.task_id = f"task_{op_name}"
        mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
        mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

        mock_task = MagicMock()
        mock_task.operator_name = op_name
        mock_ti.task = mock_task

        assert extract_job_metadata(mock_ti) is None


def test_extract_job_metadata_deferrable_check_operator():
    """Deferrable check operators push job_id under 'job_id' XCom key instead of 'return_value'."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_check_task"

    def mock_xcom_pull(task_ids=None, key=None):
        if key == "job_id":
            return "job_check_9999"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom_pull

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryCheckOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["job_id"] == "job_check_9999"
    assert metadata["project_id"] == "my-proj"
    assert metadata["location"] == "US"


def test_extract_job_metadata_bq_operator_fallback_to_scan():
    """BigQuery operator with no XCom return value falls back to task-window scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_insert_no_xcom"
    mock_ti.xcom_pull.return_value = None
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["task_start"] == "2026-06-20T10:00:00+00:00"
    assert metadata["task_end"] == "2026-06-20T10:05:00+00:00"


def test_extract_job_metadata_bq_get_data_operator_returns_list():
    """BigQueryGetDataOperator returns a list of rows in return_value; must not use list as job_id or scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import _extract_bigquery_id, extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_get_data_task"
    mock_ti.xcom_pull.return_value = [["row1_col1", "row1_col2"], ["row2_col1", "row2_col2"]]
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryGetDataOperator"
    mock_ti.task = mock_task

    assert _extract_bigquery_id(mock_ti) is None
    assert extract_job_metadata(mock_ti) is None


def test_extract_job_metadata_bq_sensor_skipped():
    """BigQuery sensors must be skipped and return None (not trigger scan storms)."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_sensor_task"
    mock_ti.xcom_pull.return_value = None
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryTableExistenceSensor"
    mock_ti.task = mock_task

    assert extract_job_metadata(mock_ti) is None


def test_bash_operator_without_dbt_or_bq_skips_scan():
    """BashOperator running a generic shell command without dbt/bq hints should not trigger a scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "echo_hello"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 1, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.bash_command = "echo hello && ls -la"
    mock_ti.task = mock_task

    assert extract_job_metadata(mock_ti) is None


def test_bash_operator_with_dbt_command_triggers_scan():
    """BashOperator running dbt should trigger a scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_run"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.bash_command = "cd /dbt && dbt run"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"


def test_sql_operator_with_postgres_conn_skips_scan():
    """SQLExecuteQueryOperator targeting Postgres should not trigger a BigQuery scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "pg_query"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 1, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "SQLExecuteQueryOperator"
    mock_task.conn_id = "postgres_default"
    mock_task.sql = "SELECT 1"
    mock_ti.task = mock_task

    assert extract_job_metadata(mock_ti) is None


def test_mapped_bigquery_operator_extracts_job_id():
    """Mapped TaskInstance (map_index >= 0) should pass map_indexes to xcom_pull."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "mapped_bq_task"
    mock_ti.map_index = 2

    def mock_xcom_pull(task_ids=None, key=None, map_indexes=None):
        if key == "return_value" and map_indexes == 2:
            return "job_mapped_42"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom_pull

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["job_id"] == "job_mapped_42"


def test_bigquery_operator_list_job_ids_returns_all():
    """Multi-statement BigQueryInsertJobOperator returning a list of job IDs should return job_ids list when multiple."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "multi_stmt_bq"
    mock_ti.xcom_pull.return_value = ["job_a", "job_b", " "]

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "EU"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["job_ids"] == ["job_a", "job_b"]
    assert "job_id" not in metadata
    assert metadata["project_id"] == "my-proj"
    assert metadata["location"] == "EU"


def test_bigquery_operator_single_list_job_id_returns_job_id():
    """BigQueryInsertJobOperator returning a single-element list returns job_id string."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "single_stmt_bq"
    mock_ti.xcom_pull.return_value = ["job_single"]

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["job_id"] == "job_single"
    assert "job_ids" not in metadata


@patch("dagtab_agent.listener.send_events_batch")
def test_listener_sends_event_for_each_job_id(mock_send_events_batch):
    """CostAgentListener should dispatch an individual event per job ID when job_ids list is present."""
    from dagtab_agent.listener import CostAgentListener
    from datetime import datetime, timezone

    mock_ti = MagicMock()
    mock_ti.task_id = "multi_bq_task"
    mock_ti.dag_id = "my_dag"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.xcom_pull.return_value = ["job_1", "job_2", "job_3"]

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    listener = CostAgentListener()
    listener.on_task_instance_success(None, mock_ti)

    mock_send_events_batch.assert_called_once()
    payloads = mock_send_events_batch.call_args[0][0]
    assert len(payloads) == 3
    sent_job_ids = [p["cloud_metadata"]["job_id"] for p in payloads]
    assert sent_job_ids == ["job_1", "job_2", "job_3"]
    for payload in payloads:
        assert payload["dag_id"] == "my_dag"
        assert payload["task_id"] == "multi_bq_task"
        assert "job_ids" not in payload["cloud_metadata"]


def test_bigquery_operator_fallback_scan_preserves_project_location_and_allow_unlabeled():
    """BigQuery operator falling back to scan should preserve project_id, location, and set allow_unlabeled=True."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_no_xcom"
    mock_ti.xcom_pull.return_value = None
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "custom-gcp-proj"
    mock_task.location = "europe-west1"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["project_id"] == "custom-gcp-proj"
    assert metadata["location"] == "europe-west1"
    assert metadata["allow_unlabeled"] is True


def test_unhydrated_task_instance_returns_none():
    """TaskInstance with task=None and no string operator should return None cleanly without AttributeError."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "unhydrated"
    mock_ti.task = None
    mock_ti.operator = None
    mock_ti.operator_name = None

    assert extract_job_metadata(mock_ti) is None


def test_unhydrated_task_instance_with_bigquery_operator_extracts_xcom():
    """TaskInstance with task=None but operator='BigQueryInsertJobOperator' extracts job_id via xcom_pull."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "unhydrated_bq"
    mock_ti.task = None
    mock_ti.operator = "BigQueryInsertJobOperator"
    mock_ti.xcom_pull.return_value = "unhydrated_job_999"

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["job_id"] == "unhydrated_job_999"


def test_gke_pod_operator_detected_as_scan_candidate():
    """GKEStartPodOperator should be recognized as a candidate for BigQuery scan attribution."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "gke_dbt_run"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "GKEStartPodOperator"
    mock_task.cmds = ["dbt", "run"]
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"


def test_python_operator_with_bq_hint_triggers_scan():
    """PythonOperator with BigQuery hint in kwargs/callable should trigger scan attribution."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_custom_bq_python"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "PythonOperator"
    mock_task.op_kwargs = {"query_type": "bigquery_export"}
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"


def test_python_operator_without_bq_hint_returns_none():
    """PythonOperator without any BigQuery or dbt hints should not trigger scan."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "standard_math"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "PythonOperator"
    mock_task.op_kwargs = {"number": 42}
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is None


def test_bigquery_operator_in_memory_job_id_fallback():
    """When xcom_pull returns None, BigQuery job ID should fall back to task.job_id attribute."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_in_memory"
    mock_ti.xcom_pull.return_value = None

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.job_id = "in_memory_bq_job_456"
    mock_task.project_id = "mem-proj"
    mock_task.location = "US"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert meta["job_id"] == "in_memory_bq_job_456"
    assert meta["project_id"] == "mem-proj"


def test_bigquery_operator_configuration_job_reference():
    """project_id and location should be extracted from task.configuration.jobReference if present."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_cfg_ref"
    mock_ti.xcom_pull.return_value = "job_from_cfg"

    mock_task = MagicMock(spec=["operator_name", "configuration"])
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.configuration = {
        "jobReference": {
            "projectId": "cfg-proj-123",
            "location": "europe-west3"
        }
    }
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta is not None
    assert meta["job_id"] == "job_from_cfg"
    assert meta["project_id"] == "cfg-proj-123"
    assert meta["location"] == "europe-west3"


def test_extract_job_metadata_fallback_start_date():
    """When start_date is None, extract_job_metadata should fall back to 5 minutes ago instead of returning None."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_scan_no_start"
    mock_ti.start_date = None
    mock_ti.end_date = datetime.now(timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.bash_command = "dbt run"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta["scan_mode"] is True
    assert "task_start" in meta
    # Ensure task_start is an ISO string parseable to datetime
    parsed_start = datetime.fromisoformat(meta["task_start"])
    assert parsed_start.tzinfo is not None


def test_extract_bigquery_id_ignores_non_string_provide_project_id_sentinel():
    """BigQueryInsertJobOperator defaults project_id to PROVIDE_PROJECT_ID (object() sentinel).
    Extractor must not put a non-string object() into project_id or location."""
    import json
    from dagtab_agent.extractors import extract_job_metadata

    sentinel = object()
    mock_ti = MagicMock()
    mock_ti.task.operator_name = "BigQueryInsertJobOperator"
    mock_ti.task.project_id = sentinel
    mock_ti.task.location = sentinel
    mock_ti.task.region = sentinel
    mock_ti.task.configuration = {"jobReference": {"projectId": "fallback-proj", "location": "EU"}}
    mock_ti.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: "bqjob_r12345" if key == "job_id" else None

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["project_id"] == "fallback-proj"
    assert metadata["location"] == "EU"
    # Must be strictly JSON serializable
    json.dumps(metadata)


def test_extract_bigquery_id_rejects_query_result_strings_in_xcom():
    """Operators like SQLExecuteQueryOperator or BigQueryGetDataOperator may push query rows
    or arbitrary strings to return_value. These must not be accepted as BigQuery job IDs."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task.operator_name = "BigQueryValueCheckOperator"
    mock_ti.task.project_id = "my-gcp-project"
    mock_ti.task.location = "US"
    mock_ti.task.configuration = {}
    mock_ti.task.job_id = None
    # Simulate PII / SQL result in return_value
    mock_ti.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: (
        "user@example.com, SSN: 123-45-6789" if key == "return_value" else None
    )

    metadata = extract_job_metadata(mock_ti)
    # Should fall back to scan mode rather than exfiltrating the return_value string as a job_id
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert "job_id" not in metadata


def test_extract_bigquery_id_falls_back_to_task_job_id_when_xcom_pull_raises():
    """If ti.xcom_pull raises an exception, _extract_bigquery_id must still check ti.task.job_id."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task.operator_name = "BigQueryInsertJobOperator"
    mock_ti.task.project_id = "my-gcp-project"
    mock_ti.task.location = "US"
    mock_ti.task.configuration = {}
    mock_ti.task.job_id = "in_memory_job_999"
    mock_ti.xcom_pull.side_effect = RuntimeError("DB session closed")

    metadata = extract_job_metadata(mock_ti)
    assert metadata == {
        "provider": "gcp_bigquery",
        "job_id": "in_memory_job_999",
        "project_id": "my-gcp-project",
        "location": "US",
    }


def test_client_get_config_strips_whitespace_and_newlines(monkeypatch):
    """Secrets mounted from Kubernetes or .env often have trailing newlines."""
    from dagtab_agent.client import _get_config

    monkeypatch.setenv("EXPLAIN_IO_API_KEY", "  exp_live_abc123\n")
    monkeypatch.setenv("EXPLAIN_IO_API_URL", " https://api.dagtab.com/api/v1/ingest\r\n ")

    api_key, key_source, api_url, url_source = _get_config()
    assert api_key == "exp_live_abc123"
    assert key_source == "env"
    assert api_url == "https://api.dagtab.com/api/v1/ingest"
    assert url_source == "env"


@patch("dagtab_agent.listener.send_event")
def test_listener_captures_failed_task_instances_and_ignores_bool_map_index(mock_send_event):
    """When a task instance fails, on_task_instance_failed must still dispatch the event,
    and boolean map_index must not be sent."""
    from dagtab_agent.listener import CostAgentListener

    mock_ti = MagicMock()
    mock_ti.map_index = True
    mock_ti.dag_id = "dbt_daily_dag"
    mock_ti.task_id = "dbt_run_models"
    mock_ti.start_date = "2026-11-06T08:00:00+00:00"

    mock_task = MagicMock()
    mock_task.operator_name = "BashOperator"
    mock_task.bash_command = "dbt run --select tag:daily"
    mock_ti.task = mock_task

    listener = CostAgentListener()
    listener.on_task_instance_failed(previous_state="running", task_instance=mock_ti, error="dbt model failed")

    mock_send_event.assert_called_once()
    sent_payload = mock_send_event.call_args[0][0]
    assert sent_payload["dag_id"] == "dbt_daily_dag"
    assert sent_payload["task_id"] == "dbt_run_models"
    assert "map_index" not in sent_payload
    assert sent_payload["cloud_metadata"]["provider"] == "gcp_bigquery_scan"


def test_is_valid_bq_job_id_length_limit():
    from dagtab_agent.extractors import _is_valid_bq_job_id

    # 1024 char valid job ID
    valid_long_id = "job_" + "a" * 1020
    assert len(valid_long_id) == 1024
    assert _is_valid_bq_job_id(valid_long_id) is True

    # 1025 char invalid job ID
    invalid_too_long = "job_" + "a" * 1021
    assert len(invalid_too_long) == 1025
    assert _is_valid_bq_job_id(invalid_too_long) is False


def test_clean_str_filters_sentinels():
    from dagtab_agent.extractors import _clean_str

    assert _clean_str("PROVIDE_PROJECT_ID") is None
    assert _clean_str("provide_project_id") is None
    assert _clean_str("<PROVIDE_PROJECT_ID>") is None
    assert _clean_str("<provide_project_id>") is None
    assert _clean_str("NONE") is None
    assert _clean_str("none") is None
    assert _clean_str("NULL") is None
    assert _clean_str("null") is None
    assert _clean_str("  valid-project-id  ") == "valid-project-id"


def test_extract_bigquery_id_short_circuits_max_fanout():
    from dagtab_agent.extractors import _extract_bigquery_id, _MAX_FANOUT_JOB_IDS

    mock_ti = MagicMock()
    mock_ti.task.operator_name = "BigQueryInsertJobOperator"
    mock_ti.task.project_id = "proj"
    mock_ti.task.location = "US"
    mock_ti.task.configuration = {}

    # Provide 100 valid job IDs
    hundred_ids = [f"job_{i}" for i in range(100)]
    mock_ti.xcom_pull.return_value = hundred_ids

    meta = _extract_bigquery_id(mock_ti)
    assert meta is not None
    assert len(meta["job_ids"]) == _MAX_FANOUT_JOB_IDS
    assert meta["job_ids"] == hundred_ids[:_MAX_FANOUT_JOB_IDS]


def test_looks_like_job_id_rejects_non_job_values():
    from dagtab_agent.extractors import _looks_like_job_id

    # Non-string values
    assert _looks_like_job_id(None) is False
    assert _looks_like_job_id(12345) is False
    assert _looks_like_job_id(["job_123"]) is False
    assert _looks_like_job_id({"job": "123"}) is False

    # Non-job strings
    assert _looks_like_job_id("ok") is False
    assert _looks_like_job_id("success") is False
    assert _looks_like_job_id("done") is False
    assert _looks_like_job_id("my_dataset.my_table") is False
    assert _looks_like_job_id("random_task_name") is False

    # Values containing whitespace
    assert _looks_like_job_id("job_123 456") is False
    assert _looks_like_job_id(" airflow_123") is False
    assert _looks_like_job_id("airflow_123 ") is False
    assert _looks_like_job_id("job_123\n") is False
    assert _looks_like_job_id("job_123\t") is False
    assert _looks_like_job_id("   ") is False


def test_looks_like_job_id_accepts_valid_job_ids():
    from dagtab_agent.extractors import _looks_like_job_id

    # Known prefixes
    assert _looks_like_job_id("airflow_dag_task_20260101") is True
    assert _looks_like_job_id("job_123456789") is True
    assert _looks_like_job_id("bquxjob_7b1234_180e8") is True
    assert _looks_like_job_id("bqux_123456") is True
    assert _looks_like_job_id("script_job_abc_123") is True
    assert _looks_like_job_id("scheduled_query_xyz_789") is True
    assert _looks_like_job_id("dbt_invocation_456") is True

    # Standard UUID strings
    assert _looks_like_job_id("c56a4180-65aa-42ec-a945-5fd21dec0538") is True
    assert _looks_like_job_id("C56A4180-65AA-42EC-A945-5FD21DEC0538") is True

    # Qualified IDs
    assert _looks_like_job_id("project:location.job_id") is True
    assert _looks_like_job_id("my-gcp-project:US.bqux_12345") is True
    assert _looks_like_job_id("custom-proj:europe-west1.c56a4180-65aa-42ec-a945-5fd21dec0538") is True


def test_split_qualified_job_id():
    from dagtab_agent.extractors import _split_qualified_job_id

    # Parses project:location.job_id into (project, location, job_id)
    project, location, job_id = _split_qualified_job_id("project:location.job_id")
    assert project == "project"
    assert location == "location"
    assert job_id == "job_id"

    # With complex GCP project and location
    p, l, j = _split_qualified_job_id("my-gcp-prod-123:europe-west3.bquxjob_9999")
    assert p == "my-gcp-prod-123"
    assert l == "europe-west3"
    assert j == "bquxjob_9999"

    # Non-qualified job ID leaves project and location as None
    p2, l2, j2 = _split_qualified_job_id("job_simple_123")
    assert p2 is None
    assert l2 is None
    assert j2 == "job_simple_123"


def test_extract_bigquery_id_returns_none_on_ok_and_falls_back_to_scan():
    from dagtab_agent.extractors import _extract_bigquery_id, extract_job_metadata
    from datetime import datetime, timezone

    mock_ti = MagicMock()
    mock_ti.task_id = "run_query"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    def mock_xcom_pull(task_ids=None, key=None, **kw):
        if key == "return_value":
            return "ok"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom_pull

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "test-project"
    mock_task.location = "US"
    mock_task.job_id = None
    mock_ti.task = mock_task

    # _extract_bigquery_id returns None when return_value is "ok"
    assert _extract_bigquery_id(mock_ti) is None

    # extract_job_metadata falls through to scan mode
    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["scan_mode"] is True
    assert metadata["project_id"] == "test-project"
    assert metadata["location"] == "US"
    assert "job_id" not in metadata


def test_extract_bigquery_id_qualified_job_id_sets_project_and_location():
    from dagtab_agent.extractors import _extract_bigquery_id

    mock_ti = MagicMock()
    mock_ti.task_id = "test_qualified_bq"
    mock_ti.task = MagicMock()
    mock_ti.task.operator_name = "BigQueryInsertJobOperator"
    mock_ti.task.project_id = None
    mock_ti.task.location = None
    mock_ti.task.configuration = {}
    mock_ti.task.job_id = None

    def mock_xcom_pull(task_ids=None, key=None, **kw):
        if key == "return_value":
            return "my-prod-project:europe-west1.job_abc123"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom_pull

    meta = _extract_bigquery_id(mock_ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert meta["job_id"] == "job_abc123"
    assert meta["project_id"] == "my-prod-project"
    assert meta["location"] == "europe-west1"


def test_taskflow_decorated_operator_scan_candidate_with_hints():
    from dagtab_agent.extractors import extract_job_metadata
    from datetime import datetime, timezone

    # 1. Decorated @task operator with hint in doc
    mock_ti_doc = MagicMock()
    mock_ti_doc.task_id = "daily_analytics"
    mock_ti_doc.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti_doc.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    mock_ti_doc.xcom_pull.return_value = None

    mock_task_doc = MagicMock()
    mock_task_doc.operator_name = "@task"
    mock_task_doc.doc = "Executes BigQuery queries for revenue attribution"
    mock_task_doc.impersonation_chain = ["sa-analytics@my-proj.iam.gserviceaccount.com"]
    mock_ti_doc.task = mock_task_doc

    meta_doc = extract_job_metadata(mock_ti_doc)
    assert meta_doc is not None
    assert meta_doc["provider"] == "gcp_bigquery_scan"
    assert meta_doc["scan_mode"] is True
    assert meta_doc.get("allow_unlabeled") is True
    assert meta_doc.get("principal_email") == "sa-analytics@my-proj.iam.gserviceaccount.com"

    # 2. Decorated operator (class name _PythonDecoratedOperator) with hint in task_id
    mock_ti_id = MagicMock()
    mock_ti_id.task_id = "dbt_transform_models"
    mock_ti_id.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti_id.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    mock_ti_id.xcom_pull.return_value = None

    mock_task_id = MagicMock()
    mock_task_id.operator_name = "PythonOperator"
    mock_task_id.__class__.__name__ = "_PythonDecoratedOperator"
    mock_task_id.doc = None
    mock_task_id.impersonation_chain = ["sa-dbt@my-proj.iam.gserviceaccount.com"]
    mock_ti_id.task = mock_task_id

    meta_id = extract_job_metadata(mock_ti_id)
    assert meta_id is not None
    assert meta_id["provider"] == "gcp_bigquery_scan"
    assert meta_id.get("allow_unlabeled") is True
    assert meta_id.get("principal_email") == "sa-dbt@my-proj.iam.gserviceaccount.com"

    # 3. Decorated operator with hint in sql attribute
    mock_ti_sql = MagicMock()
    mock_ti_sql.task_id = "custom_sql_step"
    mock_ti_sql.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti_sql.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)
    mock_ti_sql.xcom_pull.return_value = None

    mock_task_sql = MagicMock()
    mock_task_sql.operator_name = "@task"
    mock_task_sql.sql = "SELECT * FROM `my-proj.dataset.bigquery_table`"
    mock_task_sql.impersonation_chain = ["sa-sql@my-proj.iam.gserviceaccount.com"]
    mock_ti_sql.task = mock_task_sql

    meta_sql = extract_job_metadata(mock_ti_sql)
    assert meta_sql is not None
    assert meta_sql["provider"] == "gcp_bigquery_scan"
    assert meta_sql.get("allow_unlabeled") is True
    assert meta_sql.get("principal_email") == "sa-sql@my-proj.iam.gserviceaccount.com"


def test_taskflow_decorated_operator_returns_direct_job_id():
    """Verify that a TaskFlow task returning a valid job ID gets direct attribution."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_bq_taskflow"
    mock_ti.xcom_pull.return_value = "my-proj:US.bquxjob_7b1234"
    mock_task = MagicMock()
    mock_task.operator_name = "@task"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta == {
        "provider": "gcp_bigquery",
        "job_id": "bquxjob_7b1234",
        "project_id": "my-proj",
        "location": "US",
    }


def test_hint_does_not_false_positive_on_subquery():
    """Verify that words like 'subquery' containing 'bq' substring do not trigger BQ hints."""
    from dagtab_agent.extractors import _has_bq_or_dbt_hint

    mock_task = MagicMock()
    mock_task.operator_name = "PythonOperator"
    mock_task.__class__.__name__ = "PythonOperator"
    mock_task.__class__.__module__ = "airflow.operators.python"
    assert _has_bq_or_dbt_hint(mock_task, "pythonoperator", task_id="run_postgres_subquery") is False





def test_cosmos_operator_extracts_project_from_profile_config():
    """Cosmos operator with profile_config.project_id extracts project_id and gcp_bigquery_scan provider."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_dbt_model"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunLocalOperator"
    mock_task.profile_config.project_id = "my-dbt-gcp-project"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["project_id"] == "my-dbt-gcp-project"


def test_cosmos_operator_extracts_project_and_location_from_profile_mapping():
    """Cosmos operator with profile_config.profile_mapping.profile_args extracts project_id and location."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_dbt_model_mapped"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunLocalOperator"
    mock_task.profile_config.profile_mapping.profile_args = {
        "project": "cosmos-mapped-project",
        "location": "EU",
    }
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery_scan"
    assert metadata["project_id"] == "cosmos-mapped-project"
    assert metadata["location"] == "EU"


def test_cosmos_operator_extracts_model_name_and_direct_job_id():
    """Cosmos operator propagates dbt_model and direct BigQuery job_id if present."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "run_dbt_model_with_job"
    mock_ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    mock_ti.end_date = datetime(2026, 6, 20, 10, 5, 0, tzinfo=timezone.utc)

    def mock_xcom(task_ids=None, key=None):
        if key == "job_id":
            return "bquxjob_cosmos_7777"
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom

    mock_task = MagicMock()
    mock_task.operator_name = "DbtRunLocalOperator"
    mock_task.model_name = "stg_orders"
    mock_task.project_id = "my-dbt-project"
    mock_ti.task = mock_task

    metadata = extract_job_metadata(mock_ti)
    assert metadata is not None
    assert metadata["provider"] == "gcp_bigquery"
    assert metadata["project_id"] == "my-dbt-project"
    assert metadata["dbt_model"] == "stg_orders"
    assert metadata["job_id"] == "bquxjob_cosmos_7777"


def test_extract_dbt_metadata_direct_unit():
    """Direct tests for extract_dbt_metadata covering task profile_args, dataset, and invocation_id."""
    from dagtab_agent.extractors.strategies.dbt import extract_dbt_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "dbt_task_direct"
    pulled_keys = []

    def mock_xcom(task_ids=None, key=None):
        pulled_keys.append(key)
        return None

    mock_ti.xcom_pull.side_effect = mock_xcom

    mock_task = MagicMock()
    mock_task.model_name = "fct_orders"
    mock_task.invocation_id = "inv-uuid-1234"
    mock_task.profile_args = {
        "project_id": "direct-task-proj",
        "location": "US",
        "dataset": "analytics_dbt",
    }
    mock_ti.task = mock_task

    meta = extract_dbt_metadata(mock_ti)
    assert meta is not None
    assert meta["model_name"] == "fct_orders"
    assert meta["dbt_model"] == "fct_orders"
    assert meta["project_id"] == "direct-task-proj"
    assert meta["location"] == "US"
    assert meta["dataset"] == "analytics_dbt"
    assert meta["invocation_id"] == "inv-uuid-1234"
    assert "invocation_id" not in pulled_keys


def test_job_reference_none_does_not_drop_event():
    """task.configuration={'jobReference': None} must not raise AttributeError in direct or scan extraction."""
    from datetime import datetime, timezone
    from dagtab_agent.extractors import _extract_bigquery_id, extract_job_metadata

    # 1. Direct extraction via _extract_bigquery_id (project_id/location None forces job_ref.get())
    ti_direct = MagicMock()
    ti_direct.task_id = "bq_null_job_ref_direct"
    ti_direct.map_index = None
    ti_direct.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: (
        "bquxjob_nullref_123" if key == "job_id" else None
    )
    task_direct = MagicMock()
    task_direct.operator_name = "BigQueryInsertJobOperator"
    task_direct.project_id = None
    task_direct.location = None
    task_direct.region = None
    task_direct.configuration = {"jobReference": None, "query": {"query": "SELECT 1"}}
    ti_direct.task = task_direct

    direct_meta = _extract_bigquery_id(ti_direct)
    assert direct_meta is not None
    assert direct_meta["provider"] == "gcp_bigquery"
    assert direct_meta["job_id"] == "bquxjob_nullref_123"

    # 2. Scan fallback via extract_job_metadata (project_id/location None forces job_ref.get())
    ti_scan = MagicMock()
    ti_scan.task_id = "bq_null_job_ref_scan"
    ti_scan.map_index = None
    ti_scan.xcom_pull.return_value = None
    ti_scan.start_date = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    ti_scan.end_date = datetime(2026, 12, 1, 10, 1, 0, tzinfo=timezone.utc)
    task_scan = MagicMock()
    task_scan.operator_name = "BigQueryInsertJobOperator"
    task_scan.project_id = None
    task_scan.location = None
    task_scan.region = None
    task_scan.job_id = None
    task_scan.configuration = {"jobReference": None, "query": {"query": "SELECT 1"}}
    ti_scan.task = task_scan

    scan_meta = extract_job_metadata(ti_scan)
    assert scan_meta is not None
    assert scan_meta["provider"] == "gcp_bigquery_scan"


def test_direct_bq_job_preserves_dbt_model():
    """BQ operator with XCom job_id + dbt/Cosmos hint must preserve dbt_model in returned dict."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "cosmos_stg_orders_run"
    mock_ti.map_index = None
    mock_ti.xcom_pull.side_effect = lambda task_ids=None, key=None, **kw: (
        "bquxjob_dbt_direct_999" if key == "job_id" else None
    )

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-dbt-proj"
    mock_task.location = "US"
    mock_task.configuration = {}
    mock_task.model_name = "stg_orders"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery"
    assert meta["job_id"] == "bquxjob_dbt_direct_999"
    assert meta["dbt_model"] == "stg_orders"


def test_failed_task_with_airflow3_iso_string_timestamps_sets_allow_unlabeled():
    """Failed BQ task with Airflow 3 ISO string timestamps and SQL context sets allow_unlabeled=True."""
    from dagtab_agent.extractors import extract_job_metadata

    mock_ti = MagicMock()
    mock_ti.task_id = "bq_failed_af3_iso"
    mock_ti.map_index = None
    mock_ti.xcom_pull.return_value = None
    mock_ti.start_date = "2026-12-01T10:00:00+00:00"
    mock_ti.end_date = "2026-12-01T10:01:00+00:00"

    mock_task = MagicMock()
    mock_task.operator_name = "BigQueryInsertJobOperator"
    mock_task.project_id = "my-proj"
    mock_task.location = "US"
    mock_task.job_id = None
    mock_task.configuration = {}
    mock_task.sql = "SELECT 1"
    mock_ti.task = mock_task

    meta = extract_job_metadata(mock_ti, is_failed=True)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta.get("allow_unlabeled") is True


def test_shared_identifier_helpers():
    from types import SimpleNamespace
    from dagtab_agent.extractors.identifiers import _resolve_operator_name, _get_map_index, _extract_job_reference
    assert _get_map_index(SimpleNamespace(map_index=True)) is None
    assert _get_map_index(SimpleNamespace(map_index=-1)) is None
    assert _get_map_index(SimpleNamespace(map_index=3)) == 3
    task = SimpleNamespace(configuration={"jobReference": {"projectId": "p1", "location": "EU"}})
    assert _extract_job_reference(task) == ("p1", "EU")
    assert _resolve_operator_name(SimpleNamespace(operator="BigQueryInsertJobOperator"), None) == "BigQueryInsertJobOperator"


if __name__ == "__main__":
    try:
        test_extract_job_metadata_v2_mock()
        print("✅ Airflow 2.x Mock Test Passed")
        test_extract_job_metadata_v3_mock()
        print("✅ Airflow 3.x Mock Test Passed")
    except Exception as e:
        print(f"❌ Test Failed: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
