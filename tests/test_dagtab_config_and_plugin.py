import importlib
import sys
import types

from dagtab_agent.client import DEFAULT_API_URL, _get_config


def test_dagtab_env_vars_take_precedence_over_legacy(monkeypatch):
    monkeypatch.setenv("DAGTAB_API_KEY", "dagtab-key-123")
    monkeypatch.setenv("EXPLAIN_IO_API_KEY", "legacy-key-456")
    monkeypatch.setenv("DAGTAB_API_URL", "https://custom.dagtab.com/api/v1/ingest")
    monkeypatch.setenv("EXPLAIN_IO_API_URL", "https://legacy.example.com/api/v1/ingest")

    key, key_src, url, url_src = _get_config()
    assert key == "dagtab-key-123"
    assert key_src == "env"
    assert url == "https://custom.dagtab.com/api/v1/ingest"
    assert url_src == "env"


def test_dagtab_backend_url_appends_ingest_path(monkeypatch):
    monkeypatch.setenv("DAGTAB_API_KEY", "dagtab-key-123")
    monkeypatch.delenv("DAGTAB_API_URL", raising=False)
    monkeypatch.delenv("EXPLAIN_IO_API_URL", raising=False)
    monkeypatch.setenv("DAGTAB_BACKEND_URL", "https://api.dagtab.com/")
    monkeypatch.delenv("EXPLAIN_IO_BACKEND_URL", raising=False)

    key, _, url, url_src = _get_config()
    assert key == "dagtab-key-123"
    assert url == "https://api.dagtab.com/api/v1/ingest"
    assert url_src == "env"


def test_legacy_explain_io_env_vars_work_as_fallback(monkeypatch):
    monkeypatch.delenv("DAGTAB_API_KEY", raising=False)
    monkeypatch.delenv("DAGTAB_API_URL", raising=False)
    monkeypatch.delenv("DAGTAB_BACKEND_URL", raising=False)
    monkeypatch.setenv("EXPLAIN_IO_API_KEY", "legacy-key-456")
    monkeypatch.delenv("EXPLAIN_IO_API_URL", raising=False)
    monkeypatch.delenv("EXPLAIN_IO_BACKEND_URL", raising=False)

    key, key_src, url, url_src = _get_config()
    assert key == "legacy-key-456"
    assert key_src == "env"
    assert url == DEFAULT_API_URL
    assert url_src == "default"


def test_plugin_registers_with_mocked_airflow():
    saved_airflow = sys.modules.get("airflow")
    saved_pm = sys.modules.get("airflow.plugins_manager")
    try:
        sys.modules["airflow"] = types.ModuleType("airflow")
        pm = types.ModuleType("airflow.plugins_manager")
        pm.AirflowPlugin = type("AirflowPlugin", (), {})
        sys.modules["airflow.plugins_manager"] = pm

        import dagtab_agent

        importlib.reload(dagtab_agent)
        assert dagtab_agent.DagTabAgentPlugin.name == "dagtab_agent_plugin"
        assert len(dagtab_agent.DagTabAgentPlugin.listeners) == 1
        assert dagtab_agent.CostAgentPlugin is dagtab_agent.DagTabAgentPlugin
    finally:
        if saved_airflow is None:
            sys.modules.pop("airflow", None)
        else:
            sys.modules["airflow"] = saved_airflow
        if saved_pm is None:
            sys.modules.pop("airflow.plugins_manager", None)
        else:
            sys.modules["airflow.plugins_manager"] = saved_pm
