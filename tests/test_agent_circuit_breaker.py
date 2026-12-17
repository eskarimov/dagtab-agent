import os
from unittest.mock import MagicMock, patch

import requests

from dagtab_agent import client as agent_client


def _mock_resp(status_code: int, text: str = "ok"):
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.headers = {}
    return resp


def test_circuit_breaker_opens_after_3_consecutive_failures_and_recovers_after_cooldown():
    clock = [100.0]

    with patch.dict(
        os.environ,
        {"DAGTAB_API_KEY": "exp_test_key_123456", "DAGTAB_API_URL": "https://api.dagtab.com/api/v1/ingest"},
    ), patch.object(agent_client.time, "monotonic", side_effect=lambda: clock[0]):
        with patch.object(
            agent_client.requests,
            "post",
            side_effect=requests.exceptions.Timeout("timed out"),
        ) as mock_post:
            for _ in range(3):
                t = agent_client.send_event({"dag_id": "d1", "cloud_metadata": {"provider": "gcp_bigquery"}})
                assert t is not None
                t.join(timeout=2.0)

            assert mock_post.call_count == 3
            assert agent_client._is_circuit_open() is True

            # 4th send_event and send_events_batch must short-circuit without spawning or calling requests
            with patch.object(agent_client, "_spawn_send_thread") as mock_spawn:
                assert agent_client.send_event({"dag_id": "d1"}) is None
                assert agent_client.send_events_batch([{"dag_id": "d1"}, {"dag_id": "d2"}]) is None
                mock_spawn.assert_not_called()
            assert mock_post.call_count == 3

        # Advance past cooldown -> half-open probe succeeds and resets failures
        clock[0] += agent_client._CIRCUIT_COOLDOWN_SECONDS + 1.0
        assert agent_client._is_circuit_open() is False

        with patch.object(agent_client.requests, "post", return_value=_mock_resp(200)) as mock_recover:
            t = agent_client.send_event({"dag_id": "d1", "cloud_metadata": {"provider": "gcp_bigquery"}})
            assert t is not None
            t.join(timeout=2.0)
            assert mock_recover.call_count == 1

        assert agent_client._consecutive_failures == 0
        assert agent_client._is_circuit_open() is False


def test_circuit_breaker_trips_on_5xx_and_connection_error_but_not_4xx():
    with patch.dict(
        os.environ,
        {"DAGTAB_API_KEY": "exp_test_key_123456", "DAGTAB_API_URL": "https://api.dagtab.com/api/v1/ingest"},
    ):
        # 401/400 means server IS reachable -> resets consecutive failures
        with patch.object(
            agent_client.requests,
            "post",
            side_effect=[
                requests.exceptions.ConnectionError("refused"),
                _mock_resp(502, "bad gateway"),
                _mock_resp(401, "unauthorized"),
                _mock_resp(503, "unavailable"),
            ],
        ):
            for _ in range(4):
                t = agent_client.send_event({"dag_id": "d1"})
                assert t is not None
                t.join(timeout=2.0)

        assert agent_client._consecutive_failures == 1
        assert agent_client._is_circuit_open() is False


def test_diagnose_still_runs_when_circuit_breaker_is_open(capsys):
    with patch.dict(
        os.environ,
        {"DAGTAB_API_KEY": "exp_test_key_123456", "DAGTAB_API_URL": "https://api.dagtab.com/api/v1/ingest"},
    ):
        for _ in range(agent_client._CIRCUIT_FAILURE_THRESHOLD):
            agent_client._record_send_failure()
        assert agent_client._is_circuit_open() is True

        with patch.object(agent_client.requests, "get", return_value=_mock_resp(200)) as mock_get:
            agent_client.diagnose()
            mock_get.assert_called_once()

    out = capsys.readouterr().out
    assert "Connection OK" in out
