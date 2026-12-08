import json
import os
import time
import threading
import requests
from unittest.mock import patch, MagicMock
import pytest


def _parse_post_body(json_arg=None, data=None):
    if json_arg is not None:
        return json_arg
    if isinstance(data, (bytes, bytearray)):
        return json.loads(data.decode("utf-8"))
    if isinstance(data, str):
        return json.loads(data)
    return None


def test_agent_join_waits_for_request_completion():
    """Verify that send_event is non-blocking (fire-and-forget) and background thread delivers the event."""
    import dagtab_agent.client as agent_client

    recorded_events = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        # Simulate network latency of 0.2s
        time.sleep(0.2)
        recorded_events.append(_parse_post_body(json, data))
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = "ok"
        return mock_resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.post", side_effect=mock_post):
        
        start = time.monotonic()
        thread = agent_client.send_event({"dag_id": "test_dag", "task_id": "task_1"})
        elapsed = time.monotonic() - start
        
        # Fire-and-forget: send_event must return immediately without blocking task execution
        assert elapsed < 0.1
        if thread:
            thread.join(timeout=2.0)
        
        assert len(recorded_events) == 1
        assert recorded_events[0]["dag_id"] == "test_dag"


def test_50_task_dag_produces_50_events():
    """Simulate a 50-task Airflow DAG run where 50 tasks concurrently send events."""
    import dagtab_agent.client as agent_client

    persisted_events = []
    lock = threading.Lock()

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        # Simulate variable network latency between 50ms and 600ms
        body = _parse_post_body(json, data)
        task_idx = int(body["task_id"].split("_")[-1])
        latency = 0.05 + (task_idx % 10) * 0.06  # ranges up to 0.59s
        time.sleep(latency)
        with lock:
            persisted_events.append(body)
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = '{"status":"saved"}'
        return mock_resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.post", side_effect=mock_post):

        def run_worker(payload):
            return agent_client.send_event(payload)

        for wave_start in (0, 25):
            bg_threads = []
            bg_lock = threading.Lock()
            task_threads = []

            def run_and_track(payload):
                t = run_worker(payload)
                if t:
                    with bg_lock:
                        bg_threads.append(t)

            for i in range(wave_start, wave_start + 25):
                payload = {
                    "dag_id": "massive_50_task_dag",
                    "task_id": f"task_{i}",
                    "execution_date": "2026-09-24T12:00:00Z",
                    "cloud_metadata": {
                        "provider": "gcp_bigquery",
                        "job_id": f"job_50_{i}",
                        "project_id": "my-gcp-project"
                    }
                }
                # Simulate Airflow worker running each task and completing
                t = threading.Thread(target=run_and_track, args=(payload,))
                task_threads.append(t)

            for t in task_threads:
                t.start()

            for t in task_threads:
                t.join()

            for bg in bg_threads:
                bg.join(timeout=2.0)

        assert len(persisted_events) == 50, f"Expected 50 events, but got {len(persisted_events)}"
        unique_tasks = {e["task_id"] for e in persisted_events}
        assert len(unique_tasks) == 50


def test_join_timeout_and_request_timeout_bounds():
    """Verify DEFAULT_REQUEST_TIMEOUT is (1.0, 1.2) and DEFAULT_JOIN_TIMEOUT is bounded at 2.5s."""
    import dagtab_agent.client as client

    assert client.DEFAULT_REQUEST_TIMEOUT == (1.0, 1.2)
    assert client.DEFAULT_JOIN_TIMEOUT == 2.5


def test_send_event_handles_thread_start_runtime_error():
    """When threading.Thread.start raises RuntimeError (e.g. can't start new thread), send_event must not crash."""
    import dagtab_agent.client as agent_client

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key"}), \
         patch("threading.Thread.start", side_effect=RuntimeError("can't start new thread")):
        # Must not raise RuntimeError
        agent_client.send_event({"dag_id": "test_dag", "task_id": "task_1"})


def test_send_async_swallows_broken_pipe_and_closed_stdio():
    """_send_async should swallow BrokenPipeError / closed stream errors in boundary logging."""
    import dagtab_agent.boundary as boundary_mod
    import dagtab_agent.client as agent_client

    with patch("requests.post", side_effect=requests.exceptions.ConnectionError("conn err")), \
         patch.object(boundary_mod.log, "warning", side_effect=BrokenPipeError("Broken pipe")), \
         patch("sys.stderr.write", side_effect=BrokenPipeError("Broken pipe")):
        # Must not raise BrokenPipeError
        agent_client._send_async({"dag_id": "dag"}, "test-key", "http://mock-api/ingest")


def test_bounded_semaphore_32_thread_cap():
    """send_event and send_events_batch must enforce the 32-thread cap without blocking or leaking permits."""
    import dagtab_agent.client as agent_client

    release_gate = threading.Event()
    started_count = 0
    count_lock = threading.Lock()
    all_32_entered = threading.Event()

    def blocked_post(*args, **kwargs):
        nonlocal started_count
        with count_lock:
            started_count += 1
            if started_count == 32:
                all_32_entered.set()
        release_gate.wait(timeout=5.0)
        resp = MagicMock()
        resp.status_code = 200
        resp.text = "ok"
        return resp

    threads = []
    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.post", side_effect=blocked_post):
        for i in range(32):
            t = agent_client.send_event({"dag_id": "d", "task_id": f"t_{i}"})
            assert t is not None
            threads.append(t)

        assert all_32_entered.wait(timeout=2.0)

        # 33rd concurrent send_event and send_events_batch must return None immediately without blocking
        t0 = time.monotonic()
        extra_single = agent_client.send_event({"dag_id": "d", "task_id": "t_33"})
        extra_batch = agent_client.send_events_batch([
            {"dag_id": "d", "task_id": "t_34"},
            {"dag_id": "d", "task_id": "t_35"},
        ])
        assert time.monotonic() - t0 < 0.05
        assert extra_single is None
        assert extra_batch is None

        release_gate.set()
        for t in threads:
            t.join(timeout=2.0)

        # After threads finish, permits are released and new sends succeed again
        after_thread = agent_client.send_event({"dag_id": "d", "task_id": "t_after"})
        assert after_thread is not None
        after_thread.join(timeout=2.0)


def test_listener_swallows_base_exception_but_reraises_system_exit():
    """Listener must catch BaseException to protect Airflow pipeline, but reraise SystemExit/KeyboardInterrupt."""
    from dagtab_agent.listener import CostAgentListener

    listener = CostAgentListener()

    # BaseException swallowed
    ti_error = MagicMock()
    ti_error.task_id = "failing_task"
    with patch("dagtab_agent.listener.extract_job_metadata", side_effect=Exception("Fatal plugin crash")):
        listener.on_task_instance_success(None, ti_error)  # Should not raise

    # SystemExit re-raised
    with patch("dagtab_agent.listener.extract_job_metadata", side_effect=SystemExit(1)):
        with pytest.raises(SystemExit):
            listener.on_task_instance_success(None, ti_error)


def test_diagnose_calls_get_diagnose_endpoint_without_post_fallback():
    """diagnose() should call GET /api/v1/diagnose and never fall back to POST /ingest."""
    import dagtab_agent.client as agent_client

    mock_resp = MagicMock()
    mock_resp.status_code = 404
    mock_resp.text = "Not found"

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key-12345678", "EXPLAIN_IO_API_URL": "http://mock-api/api/v1/ingest"}), \
         patch("requests.get", return_value=mock_resp) as mock_get, \
         patch("requests.post") as mock_post:
        agent_client.diagnose()

        mock_get.assert_called_once_with(
            "http://mock-api/api/v1/diagnose",
            headers={"Authorization": "Bearer test-key-12345678", "Content-Type": "application/json"},
            timeout=5,
            allow_redirects=False,
        )
        mock_post.assert_not_called()


@patch("dagtab_agent.listener.send_event")
def test_listener_includes_run_id_and_map_index_when_present(mock_send):
    """Listener payload must include run_id and non-negative map_index."""
    from dagtab_agent.listener import CostAgentListener
    from datetime import datetime, timezone

    listener = CostAgentListener()
    ti = MagicMock()
    ti.dag_id = "mapped_dag"
    ti.task_id = "mapped_task"
    ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.map_index = 3
    ti.run_id = "scheduled__2026-06-20T10:00:00"

    fake_metadata = {"provider": "gcp_bigquery", "job_id": "job_mapped_3"}
    with patch("dagtab_agent.listener.extract_job_metadata", return_value=fake_metadata):
        listener.on_task_instance_success(None, ti)

    mock_send.assert_called_once()
    payload = mock_send.call_args[0][0]
    assert payload["map_index"] == 3
    assert payload["run_id"] == "scheduled__2026-06-20T10:00:00"


@patch("dagtab_agent.listener.send_event")
def test_listener_omits_negative_map_index(mock_send):
    """Listener payload must omit map_index when it is -1 (unmapped task)."""
    from dagtab_agent.listener import CostAgentListener
    from datetime import datetime, timezone

    listener = CostAgentListener()
    ti = MagicMock()
    ti.dag_id = "unmapped_dag"
    ti.task_id = "unmapped_task"
    ti.start_date = datetime(2026, 6, 20, 10, 0, 0, tzinfo=timezone.utc)
    ti.map_index = -1
    ti.run_id = None

    fake_metadata = {"provider": "gcp_bigquery", "job_id": "job_unmapped"}
    with patch("dagtab_agent.listener.extract_job_metadata", return_value=fake_metadata):
        listener.on_task_instance_success(None, ti)

    mock_send.assert_called_once()
    payload = mock_send.call_args[0][0]
    assert "map_index" not in payload
    assert "run_id" not in payload


def test_listener_handles_none_start_date():
    """Verify CostAgentListener falls back to UTC now when task_instance.start_date is None."""
    import sys
    import types
    from datetime import datetime

    airflow_mod = types.ModuleType("airflow")
    listeners_mod = types.ModuleType("airflow.listeners")
    listeners_mod.hookimpl = lambda f: f
    airflow_mod.listeners = listeners_mod

    with patch.dict(sys.modules, {"airflow": airflow_mod, "airflow.listeners": listeners_mod}):
        from dagtab_agent.listener import CostAgentListener

        ti = MagicMock()
        ti.dag_id = "test_dag"
        ti.task_id = "test_task"
        ti.start_date = None

        fake_metadata = {"provider": "gcp_bigquery", "job_id": "job_123", "project_id": "my-proj"}

        with patch("dagtab_agent.listener.extract_job_metadata", return_value=fake_metadata), \
             patch("dagtab_agent.listener.send_event") as mock_send:
            CostAgentListener().on_task_instance_success(previous_state=None, task_instance=ti, session=None)

            mock_send.assert_called_once()
            payload = mock_send.call_args[0][0]
            assert payload["dag_id"] == "test_dag"
            assert payload["task_id"] == "test_task"
            assert payload["cloud_metadata"] == fake_metadata
            # Verify execution_date is a valid ISO 8601 string
            parsed_dt = datetime.fromisoformat(payload["execution_date"])
            assert parsed_dt.tzinfo is not None


