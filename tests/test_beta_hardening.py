from datetime import datetime, timedelta, timezone
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

from dagtab_agent.client import _compute_timeout
from dagtab_agent.extractors import extract_job_metadata, identifiers, principal
from dagtab_agent.extractors.strategies import bigquery as bq_strat
from dagtab_agent.extractors.strategies import containers
from dagtab_agent.extractors.strategies import dbt as dbt_strat


def test_gce_metadata_probe_bounds_blocking_dns_and_does_not_cache_timeout():
    principal._reset_principal_cache()
    release_event = threading.Event()

    def slow_get(*args, **kwargs):
        release_event.wait(timeout=5.0)
        raise RuntimeError("dns hung")

    t0 = time.monotonic()
    try:
        with patch("requests.get", side_effect=slow_get) as mock_get:
            res1 = principal._probe_gce_metadata_email()
            elapsed = time.monotonic() - t0
            res2 = principal._probe_gce_metadata_email()
    finally:
        release_event.set()

    assert res1 is None
    assert res2 is None
    assert elapsed < 0.6
    assert mock_get.call_count == 2  # timeouts are not cached; retries stay semaphore-bounded


def test_gce_metadata_probe_semaphore_exhaustion_does_not_poison_cache():
    principal._reset_principal_cache()
    exhausted_sem = threading.BoundedSemaphore(1)
    assert exhausted_sem.acquire(blocking=False)

    fake_resp = SimpleNamespace(status_code=200, text="svc@my-proj.iam.gserviceaccount.com")
    try:
        with patch.object(principal, "_METADATA_THREAD_SEMAPHORE", exhausted_sem):
            with patch("requests.get", return_value=fake_resp) as mock_get:
                res_exhausted = principal._probe_gce_metadata_email()
                assert res_exhausted is None
                assert mock_get.call_count == 0

            exhausted_sem.release()

            with patch("requests.get", return_value=fake_resp) as mock_get:
                res_after = principal._probe_gce_metadata_email()
                assert res_after == "svc@my-proj.iam.gserviceaccount.com"
                assert mock_get.call_count == 1
    finally:
        principal._reset_principal_cache()


def test_collect_fanout_job_ids_caps_inspected_items():
    items = [f"not_a_job_{i}" for i in range(600)] + ["job_after_cap_1234"]
    result = identifiers._collect_fanout_job_ids(items, identifiers._looks_like_job_id)
    assert result is None


def test_collect_attr_texts_bounds_per_attr_and_total_bytes():
    huge = "x" * 50_000 + " bigquery"
    task = SimpleNamespace(
        bash_command=huge,
        sql=huge,
        op_kwargs={f"k{i}": "v" * 2000 for i in range(200)},
    )
    texts = containers._collect_attr_texts(task, ("bash_command", "sql", "op_kwargs"))
    assert sum(len(t) for t in texts) <= containers._MAX_TOTAL_ATTR_BYTES
    assert all("bigquery" not in t for t in texts)


def test_qualified_job_id_overrides_task_default_project_and_location_in_bq_and_dbt():
    task = SimpleNamespace(
        operator_name="BigQueryInsertJobOperator",
        project_id="proj-a",
        location="US",
        job_id="proj-b:EU.job_cross_1234",
    )
    ti = SimpleNamespace(task=task, task_id="t1", xcom_pull=lambda **kw: None)
    meta = bq_strat._extract_bigquery_id(ti)
    assert meta["job_id"] == "job_cross_1234"
    assert meta["project_id"] == "proj-b"
    assert meta["location"] == "EU"

    dbt_task = SimpleNamespace(
        operator_name="DbtRunOperator",
        project_id="proj-a",
        location="US",
        job_id="proj-b:EU.dbt_job_5678",
    )
    dbt_ti = SimpleNamespace(task=dbt_task, task_id="t2", xcom_pull=lambda **kw: None)
    dbt_meta = dbt_strat.extract_dbt_metadata(dbt_ti, dbt_task)
    assert dbt_meta["job_id"] == "dbt_job_5678"
    assert dbt_meta["project_id"] == "proj-b"
    assert dbt_meta["location"] == "EU"


def test_airflow3_failed_bq_task_without_end_date_sets_allow_unlabeled():
    task = SimpleNamespace(
        operator_name="BigQueryInsertJobOperator",
        project_id="proj-a",
        configuration={"query": {"query": "SELECT 1"}},
    )
    # Airflow 3.x RuntimeTaskInstance omits end_date on failure
    ti = SimpleNamespace(
        task=task,
        task_id="bq_fail",
        start_date=datetime.now(timezone.utc) - timedelta(seconds=10),
        xcom_pull=lambda **kw: None,
    )
    meta = extract_job_metadata(ti, task=task, is_failed=True)
    assert meta is not None
    assert meta["provider"] == "gcp_bigquery_scan"
    assert meta.get("allow_unlabeled") is True


def test_compute_timeout_never_exceeds_small_budget():
    for budget in (0.11, 0.15, 0.18, 0.5, 2.0):
        c, r = _compute_timeout(budget)
        assert c > 0 and r > 0
        assert c + r <= budget + 1e-9


def test_extract_job_metadata_calls_hint_helper_at_most_once():
    task = SimpleNamespace(operator_name="BashOperator", bash_command="bq query 'SELECT 1'")
    ti = SimpleNamespace(
        task=task,
        task_id="run_bq_cli",
        start_date=datetime.now(timezone.utc) - timedelta(seconds=5),
        end_date=datetime.now(timezone.utc),
    )
    with patch("dagtab_agent.extractors._has_bq_or_dbt_hint", return_value=True) as mock_hint:
        extract_job_metadata(ti, task=task)
    assert mock_hint.call_count <= 1


def test_qualified_job_id_overrides_defaults_across_xcom_fanout_and_listener():
    # Single-entry fanout in identifiers._collect_fanout_job_ids
    fanout = identifiers._collect_fanout_job_ids(
        ["proj-b:EU.job_fanout_1"],
        identifiers._looks_like_job_id,
        project_id="proj-a",
        location="US",
    )
    assert fanout == {"job_id": "job_fanout_1", "project_id": "proj-b", "location": "EU"}

    # BigQuery XCom single-id
    bq_task = SimpleNamespace(
        operator_name="BigQueryInsertJobOperator",
        project_id="proj-a",
        location="US",
    )
    bq_ti = SimpleNamespace(
        task=bq_task,
        task_id="t_xcom",
        xcom_pull=lambda **kw: "proj-b:EU.job_xcom_1" if kw.get("key") == "job_id" else None,
    )
    assert bq_strat._extract_bigquery_id(bq_ti) == {
        "provider": "gcp_bigquery",
        "job_id": "job_xcom_1",
        "project_id": "proj-b",
        "location": "EU",
    }

    # dbt XCom single-id and single-entry fanout
    for xcom_val in ("proj-b:EU.dbt_xcom_1", ["proj-b:EU.dbt_xcom_1"]):
        dbt_task = SimpleNamespace(operator_name="DbtRunOperator", project_id="proj-a", location="US")
        dbt_ti = SimpleNamespace(
            task=dbt_task,
            task_id="t_dbt_xcom",
            xcom_pull=lambda v=xcom_val, **kw: v if kw.get("key") == "job_id" else None,
        )
        meta = dbt_strat.extract_dbt_metadata(dbt_ti, dbt_task)
        assert meta["job_id"] == "dbt_xcom_1"
        assert meta["project_id"] == "proj-b"
        assert meta["location"] == "EU"

    # Listener single qualified job_id branch
    from dagtab_agent import listener

    sent = []
    ti = SimpleNamespace(dag_id="d1", task_id="t1", start_date=datetime.now(timezone.utc))
    raw_meta = {
        "provider": "gcp_bigquery",
        "job_id": "proj-b:EU.job_listener_1",
        "project_id": "proj-a",
        "location": "US",
    }
    with patch.object(listener, "extract_job_metadata", return_value=raw_meta), patch.object(
        listener, "send_event", side_effect=lambda p: sent.append(p)
    ):
        listener._handle_task_completion(ti, hook_name="on_task_instance_success")
    assert len(sent) == 1
    assert sent[0]["cloud_metadata"]["job_id"] == "job_listener_1"
    assert sent[0]["cloud_metadata"]["project_id"] == "proj-b"
    assert sent[0]["cloud_metadata"]["location"] == "EU"


def test_resolve_principal_bounds_hanging_get_connection_and_short_circuits(monkeypatch):
    import sys

    release_event = threading.Event()
    cred_calls = []

    class StubGoogleBaseHook:
        def __init__(self, gcp_conn_id="google_cloud_default"):
            self.gcp_conn_id = gcp_conn_id

        def get_connection(self, conn_id):
            release_event.wait(timeout=2.0)
            return SimpleNamespace(
                extra_dejson={"keyfile_dict": {"client_email": "slow@proj.iam.gserviceaccount.com"}}
            )

        def get_credentials(self):
            cred_calls.append(1)
            return SimpleNamespace(service_account_email="late@proj.iam.gserviceaccount.com")

    stub_mod = SimpleNamespace(GoogleBaseHook=StubGoogleBaseHook)
    monkeypatch.setitem(sys.modules, "airflow.providers.google.common.hooks.base_google", stub_mod)
    monkeypatch.setattr(principal, "_probe_gce_metadata_email", lambda *a, **kw: None)
    monkeypatch.setattr(principal, "_METADATA_TIMEOUT_SECONDS", 0.05)
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)

    t0 = time.monotonic()
    try:
        res = principal._resolve_principal(SimpleNamespace(gcp_conn_id="my_gcp"))
        elapsed = time.monotonic() - t0
    finally:
        release_event.set()

    assert res is None
    assert elapsed < 0.2
    assert cred_calls == []


def test_resolve_principal_uses_hook_get_credentials_when_extra_dejson_empty(monkeypatch):
    import sys

    class StubGoogleBaseHook:
        def __init__(self, gcp_conn_id="google_cloud_default"):
            self.gcp_conn_id = gcp_conn_id

        def get_connection(self, conn_id):
            return SimpleNamespace(extra_dejson={})

        def get_credentials(self):
            return SimpleNamespace(service_account_email="wi@proj.iam.gserviceaccount.com")

    stub_mod = SimpleNamespace(GoogleBaseHook=StubGoogleBaseHook)
    monkeypatch.setitem(sys.modules, "airflow.providers.google.common.hooks.base_google", stub_mod)
    monkeypatch.setattr(principal, "_probe_gce_metadata_email", lambda *a, **kw: None)
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)

    assert (
        principal._resolve_principal(SimpleNamespace(gcp_conn_id="google_cloud_default"))
        == "wi@proj.iam.gserviceaccount.com"
    )


def test_gce_metadata_probe_short_budget_timeout_does_not_poison_cache():
    principal._reset_principal_cache()
    release_event = threading.Event()
    sem = threading.BoundedSemaphore(2)
    fake_resp = SimpleNamespace(status_code=200, text="svc@my-proj.iam.gserviceaccount.com")
    calls = []

    def get(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            release_event.wait(timeout=5.0)
            raise RuntimeError("slow")
        return fake_resp

    try:
        with patch.object(principal, "_METADATA_THREAD_SEMAPHORE", sem):
            with patch("requests.get", side_effect=get):
                assert principal._probe_gce_metadata_email(0.01) is None
                assert principal._probe_gce_metadata_email() == "svc@my-proj.iam.gserviceaccount.com"
    finally:
        release_event.set()
        for _ in range(100):
            if sem.acquire(blocking=False):
                sem.release()
                if sem._value == 2:  # type: ignore[attr-defined]
                    break
            time.sleep(0.01)
        principal._reset_principal_cache()
    assert len(calls) == 2
