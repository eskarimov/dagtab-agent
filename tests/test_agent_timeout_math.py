import json
import os
import time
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
from dagtab_agent.client import (
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_TOTAL_SEND_BUDGET,
    DEFAULT_JOIN_TIMEOUT,
    _compute_timeout,
    _get_batch_api_url,
    _send_batch_async,
    send_events_batch,
)
from dagtab_agent.listener import CostAgentListener


def test_join_timeout_exceeds_request_budget():
    connect_timeout, read_timeout = DEFAULT_REQUEST_TIMEOUT
    max_request_time = connect_timeout + read_timeout
    assert DEFAULT_JOIN_TIMEOUT > max_request_time, (
        f"DEFAULT_JOIN_TIMEOUT ({DEFAULT_JOIN_TIMEOUT}s) must exceed total request timeout ({max_request_time}s) "
        "to prevent premature thread termination on worker subprocess exit"
    )
    assert DEFAULT_JOIN_TIMEOUT > DEFAULT_TOTAL_SEND_BUDGET


def test_get_batch_api_url():
    assert _get_batch_api_url("https://api.dagtab.com/api/v1/ingest") == "https://api.dagtab.com/api/v1/ingest/batch"
    assert _get_batch_api_url("https://api.dagtab.com/api/v1/ingest/") == "https://api.dagtab.com/api/v1/ingest/batch"
    assert _get_batch_api_url("https://api.dagtab.com/api/v1/ingest/batch") == "https://api.dagtab.com/api/v1/ingest/batch"
    assert _get_batch_api_url("http://mock-api/ingest") == "http://mock-api/ingest/batch"


def test_send_events_batch_reuses_session_and_posts_all():
    """send_events_batch should post multi-event batch to /batch in a single request."""
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data), "headers": headers, "timeout": timeout})
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = '{"status":"saved","count":3}'
        return mock_resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.Session.post", side_effect=mock_post):
        payloads = [
            {"dag_id": "dag1", "task_id": "task1", "job_id": "job_1"},
            {"dag_id": "dag1", "task_id": "task1", "job_id": "job_2"},
            {"dag_id": "dag1", "task_id": "task1", "job_id": "job_3"},
        ]
        thread = send_events_batch(payloads)
        if thread:
            thread.join(timeout=2.0)

    assert len(posted_calls) == 1
    assert posted_calls[0]["url"] == "http://mock-api/ingest/batch"
    assert posted_calls[0]["json"] == {"events": payloads}
    assert posted_calls[0]["headers"]["Authorization"] == "Bearer test-key"


@pytest.mark.parametrize("status_code", [404, 405])
def test_send_events_batch_fallback_to_sequential_on_404_or_405(status_code):
    """When the batch endpoint returns 404 or 405, fall back to sequential POSTs to api_url."""
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data), "headers": headers, "timeout": timeout})
        mock_resp = MagicMock()
        if "/batch" in url:
            mock_resp.status_code = status_code
            mock_resp.text = "Not Found" if status_code == 404 else "Method Not Allowed"
        else:
            mock_resp.status_code = 200
            mock_resp.text = '{"status":"saved"}'
        return mock_resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.Session.post", side_effect=mock_post):
        payloads = [
            {"dag_id": "dag1", "task_id": "task1", "job_id": "job_1"},
            {"dag_id": "dag1", "task_id": "task1", "job_id": "job_2"},
        ]
        thread = send_events_batch(payloads)
        if thread:
            thread.join(timeout=2.0)

    # 1 batch attempt + 2 sequential fallbacks = 3 calls
    assert len(posted_calls) == 3
    assert posted_calls[0]["url"] == "http://mock-api/ingest/batch"
    assert posted_calls[0]["json"] == {"events": payloads}
    assert posted_calls[1]["url"] == "http://mock-api/ingest"
    assert posted_calls[1]["json"] == payloads[0]
    assert posted_calls[2]["url"] == "http://mock-api/ingest"
    assert posted_calls[2]["json"] == payloads[1]


def test_send_events_batch_single_payload_posts_directly():
    """send_events_batch with len(payloads) == 1 should post directly to api_url."""
    posted_calls = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        posted_calls.append({"url": url, "json": _parse_post_body(json, data)})
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = '{"status":"saved"}'
        return mock_resp

    with patch.dict(os.environ, {"EXPLAIN_IO_API_KEY": "test-key", "EXPLAIN_IO_API_URL": "http://mock-api/ingest"}), \
         patch("requests.Session.post", side_effect=mock_post):
        payloads = [{"dag_id": "dag1", "task_id": "task1", "job_id": "job_single"}]
        thread = send_events_batch(payloads)
        if thread:
            thread.join(timeout=2.0)

    assert len(posted_calls) == 1
    assert posted_calls[0]["url"] == "http://mock-api/ingest"
    assert posted_calls[0]["json"] == payloads[0]


def test_listener_dispatches_via_send_events_batch_for_multiple_queries():
    """CostAgentListener should invoke send_events_batch when len(job_ids) > 1."""
    listener = CostAgentListener()
    mock_ti = MagicMock()
    mock_ti.task_id = "multi_job_task"
    mock_ti.dag_id = "dag_batch"
    mock_ti.start_date = None

    fake_metadata = {
        "provider": "gcp_bigquery",
        "job_ids": ["bq_job_1", "bq_job_2"],
        "project_id": "my-project",
    }

    with patch("dagtab_agent.listener.extract_job_metadata", return_value=fake_metadata), \
         patch("dagtab_agent.listener.send_events_batch") as mock_batch:
        listener.on_task_instance_success(None, mock_ti)

    mock_batch.assert_called_once()
    payloads = mock_batch.call_args[0][0]
    assert len(payloads) == 2
    assert payloads[0]["cloud_metadata"]["job_id"] == "bq_job_1"
    assert payloads[1]["cloud_metadata"]["job_id"] == "bq_job_2"
    assert "job_ids" not in payloads[0]["cloud_metadata"]
    assert "job_ids" not in payloads[1]["cloud_metadata"]


@pytest.mark.parametrize("budget", [0.25, 0.5, 1.0, 1.5, 2.0, 5.0])
def test_compute_timeout_respects_budget_sum(budget):
    connect_t, read_t = _compute_timeout(budget)
    assert connect_t <= DEFAULT_REQUEST_TIMEOUT[0]
    assert read_t <= DEFAULT_REQUEST_TIMEOUT[1]
    assert connect_t + read_t <= budget + 1e-9


def test_send_batch_async_enforces_additive_timeout_within_budget():
    observed_timeouts = []

    def mock_post(url, json=None, data=None, headers=None, timeout=None, **kwargs):
        observed_timeouts.append((url, timeout))
        resp = MagicMock()
        if "/batch" in url:
            resp.status_code = 404
            resp.text = "Not Found"
        else:
            resp.status_code = 200
            resp.text = "ok"
        return resp

    mock_sess = MagicMock()
    mock_sess.post.side_effect = mock_post

    # 1. Single payload with 0.8s remaining deadline
    deadline_single = time.monotonic() + 0.8
    _send_batch_async(
        [{"dag_id": "d1"}],
        api_key="k",
        api_url="http://mock-api/ingest",
        session=mock_sess,
        deadline=deadline_single,
    )
    assert len(observed_timeouts) == 1
    c1, r1 = observed_timeouts[0][1]
    assert c1 + r1 <= 0.8 + 1e-6

    # 2. Multi-payload chunk + 404 fallback with 1.2s remaining deadline
    observed_timeouts.clear()
    deadline_batch = time.monotonic() + 1.2
    _send_batch_async(
        [{"dag_id": "d1"}, {"dag_id": "d2"}],
        api_key="k",
        api_url="http://mock-api/ingest",
        session=mock_sess,
        deadline=deadline_batch,
    )
    assert len(observed_timeouts) == 3
    for _url, (ct, rt) in observed_timeouts:
        assert ct + rt <= 1.2 + 1e-6
