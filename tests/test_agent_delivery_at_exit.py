import os
import sys
import time
import threading
import subprocess
from http.server import HTTPServer, BaseHTTPRequestHandler
from unittest.mock import MagicMock
import pytest
from dagtab_agent.client import DEFAULT_JOIN_TIMEOUT


class _CaptureHandler(BaseHTTPRequestHandler):
    received_requests = []
    delay = 0.0

    def do_POST(self):
        if self.delay > 0:
            time.sleep(self.delay)
        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length)
        _CaptureHandler.received_requests.append({
            "path": self.path,
            "headers": dict(self.headers),
            "body": body,
        })
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok"}')

    def log_message(self, format, *args):
        pass


@pytest.fixture(autouse=True)
def reset_handler():
    _CaptureHandler.received_requests.clear()
    _CaptureHandler.delay = 0.0
    yield
    _CaptureHandler.received_requests.clear()
    _CaptureHandler.delay = 0.0


def test_agent_delivery_survives_process_exit():
    """Verify that when an Airflow hook runs and process calls os._exit(0), the webhook is delivered."""
    server = HTTPServer(("127.0.0.1", 0), _CaptureHandler)
    port = server.server_address[1]

    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    code = f"""
import os
import sys
from unittest.mock import MagicMock
from dagtab_agent.listener import _handle_task_completion

os.environ["EXPLAIN_IO_API_KEY"] = "test_key_123"
os.environ["EXPLAIN_IO_BACKEND_URL"] = "http://127.0.0.1:{port}"

ti = MagicMock()
ti.dag_id = "test_dag"
ti.task_id = "test_task"
ti.operator = "BigQueryInsertJobOperator"
ti.start_date = None
ti.end_date = None
ti.xcom_pull.return_value = "bqux_job_12345"

_handle_task_completion(ti, None, "test_hook")
os._exit(0)
"""
    agent_src = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "agent", "src")
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{agent_src}:{env.get('PYTHONPATH', '')}"

    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, env=env, timeout=10)
    server.shutdown()
    server.server_close()

    assert proc.returncode == 0
    assert len(_CaptureHandler.received_requests) == 1
    req = _CaptureHandler.received_requests[0]
    assert req["path"] == "/api/v1/ingest"
    assert "Bearer test_key_123" in req["headers"].get("Authorization", "")


def test_agent_batch_delivery_survives_process_exit():
    """Verify that batch events are delivered before os._exit(0)."""
    server = HTTPServer(("127.0.0.1", 0), _CaptureHandler)
    port = server.server_address[1]

    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    code = f"""
import os
import sys
from unittest.mock import MagicMock
from dagtab_agent.listener import _handle_task_completion

os.environ["EXPLAIN_IO_API_KEY"] = "test_key_batch_123"
os.environ["EXPLAIN_IO_BACKEND_URL"] = "http://127.0.0.1:{port}"

ti = MagicMock()
ti.dag_id = "test_dag_batch"
ti.task_id = "test_task_batch"
ti.operator = "BigQueryInsertJobOperator"
ti.start_date = None
ti.end_date = None
ti.xcom_pull.return_value = ["bqux_job_batch_1", "bqux_job_batch_2"]

_handle_task_completion(ti, None, "test_hook")
os._exit(0)
"""
    agent_src = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "agent", "src")
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{agent_src}:{env.get('PYTHONPATH', '')}"

    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, env=env, timeout=10)
    server.shutdown()
    server.server_close()

    assert proc.returncode == 0
    assert len(_CaptureHandler.received_requests) == 1
    req = _CaptureHandler.received_requests[0]
    assert req["path"] == "/api/v1/ingest/batch"
    assert "Bearer test_key_batch_123" in req["headers"].get("Authorization", "")
    import json
    data = json.loads(req["body"])
    assert "events" in data
    assert len(data["events"]) == 2
    job_ids = [e["cloud_metadata"]["job_id"] for e in data["events"]]
    assert job_ids == ["bqux_job_batch_1", "bqux_job_batch_2"]


def test_slow_server_returns_within_join_timeout_without_raising():
    """Verify that if the server is slow, the hook returns within bounded DEFAULT_JOIN_TIMEOUT without raising."""
    _CaptureHandler.delay = 5.0  # longer than DEFAULT_JOIN_TIMEOUT (2.5s)
    server = HTTPServer(("127.0.0.1", 0), _CaptureHandler)
    port = server.server_address[1]

    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    code = f"""
import os
import sys
import time
from unittest.mock import MagicMock
from dagtab_agent.listener import _handle_task_completion
from dagtab_agent.client import DEFAULT_JOIN_TIMEOUT

os.environ["EXPLAIN_IO_API_KEY"] = "test_key_slow"
os.environ["EXPLAIN_IO_BACKEND_URL"] = "http://127.0.0.1:{port}"

ti = MagicMock()
ti.dag_id = "test_dag_slow"
ti.task_id = "test_task_slow"
ti.operator = "BigQueryInsertJobOperator"
ti.start_date = None
ti.end_date = None
ti.xcom_pull.return_value = "bqux_job_slow_1"

start = time.monotonic()
_handle_task_completion(ti, None, "test_hook")
elapsed = time.monotonic() - start

# Allow modest overhead (1.0s) above DEFAULT_JOIN_TIMEOUT
max_allowed = DEFAULT_JOIN_TIMEOUT + 1.0
if elapsed > max_allowed:
    sys.exit(2)
sys.exit(0)
"""
    agent_src = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "agent", "src")
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = f"{agent_src}:{env.get('PYTHONPATH', '')}"

    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, env=env, timeout=10)
    server.shutdown()
    server.server_close()

    assert proc.returncode == 0, f"Process exited with {proc.returncode}: stderr={proc.stderr.decode()}"
