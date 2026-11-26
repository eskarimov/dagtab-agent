from __future__ import annotations

try:
    from airflow.plugins_manager import AirflowPlugin
except ImportError:
    # Airflow is not installed (e.g. running unit tests outside Airflow).
    # Skip plugin registration entirely.
    pass
else:
    # Never crash the customer's Airflow cluster on plugin load
    try:
        from dagtab_agent.listener import DagTabAgentListener

        class DagTabAgentPlugin(AirflowPlugin):
            name = "dagtab_agent_plugin"
            listeners = [DagTabAgentListener()]
    except Exception as exc:  # pragma: no cover
        import logging

        logging.getLogger("airflow.plugins.dagtab_agent").warning(
            "DagTab Agent failed to load; running in degraded no-op mode: %s", exc
        )

        class DagTabAgentPlugin(AirflowPlugin):
            name = "dagtab_agent_plugin"
            listeners = []

    CostAgentPlugin = DagTabAgentPlugin
