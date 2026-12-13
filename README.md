# DagTab — Apache Airflow Cost Agent

[![PyPI](https://img.shields.io/pypi/v/dagtab-agent.svg)](https://pypi.org/project/dagtab-agent/)
[![CI](https://github.com/eskarimov/dagtab-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/eskarimov/dagtab-agent/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](https://pypi.org/project/dagtab-agent/)
[![Airflow](https://img.shields.io/badge/Airflow-2.5%2B%20%7C%203.x-017CEE.svg)](https://airflow.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](https://github.com/eskarimov/dagtab-agent/blob/main/LICENSE)

**DagTab** is an open-source Apache Airflow Listener plugin that automatically attributes Google Cloud BigQuery compute costs to the exact DAG and Task that triggered them — with **zero DAG code changes**.

## Features

- **Zero Code Changes** — Uses Airflow's [Listener API](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/listeners.html) (`on_task_instance_success` and `on_task_instance_failed`) to automatically capture BigQuery job IDs and dbt/container scan windows.
- **Zero Blast Radius** — Protected by `@never_crash_pipeline` boundaries, bounded daemon threads (`BoundedSemaphore(32)`), and strict HTTP timeouts (`<= 2.5s` join cap). If the DagTab API is unreachable, your DAG still succeeds.
- **Metadata-Only & Auditable** — Pure Python (`~1k` LOC, single runtime dependency: `requests`). Never reads your query results, never calls `Variable.get()`, and never exports unrelated XCom values.
- **Instant Dashboard** — View pipeline costs, projected monthly spend, and top queries at [dagtab.com](https://dagtab.com).

## How It Works

```text
┌──────────────┐     ┌─────────────────────┐     ┌──────────────────┐
│  Airflow      │     │  DagTab Agent        │     │  DagTab API      │
│  (Worker)     │────▶│  (Listener Plugin)   │────▶│  (Backend)       │
│               │     │                     │     │                  │
│  Task finishes│     │  1. Intercepts event │     │  Fetches BQ cost │
│               │     │  2. Extracts job ID  │     │  via GCP IAM     │
│               │     │  3. POSTs async      │     │  impersonation   │
└──────────────┘     └─────────────────────┘     └──────────────────┘
```

## Requirements

| Dependency | Minimum Version | Notes |
| --- | --- | --- |
| Python | `3.9+` | Tested on Python 3.9, 3.10, 3.11, 3.12, and 3.13 |
| Apache Airflow | `2.5.0+` | Supports Airflow 2.5–2.10 and Airflow 3.x (Listener API was introduced in 2.5) |

---

## Quick Start

```bash
pip install dagtab-agent
```

Set your API key from [dagtab.com/settings](https://dagtab.com/settings) as an environment variable:

```bash
export DAGTAB_API_KEY="your-api-key"
```

Verify the plugin is registered:

```bash
airflow plugins
```

You should see `dagtab_agent_plugin` in the output.

---

## Installation by Platform

### Self-Hosted: Docker (Recommended)

Extend the official Airflow image:

```dockerfile
FROM apache/airflow:3.1.6

USER airflow
RUN pip install --no-cache-dir dagtab-agent
```

Pass `DAGTAB_API_KEY` in `docker-compose.yaml` (or Kubernetes Secret / Helm values):

```yaml
environment:
  DAGTAB_API_KEY: ${DAGTAB_API_KEY}
```

### AWS MWAA

1. Add to your `requirements.txt` (matching your MWAA Airflow/Python constraints):
   ```txt
   --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.1/constraints-3.11.txt"
   dagtab-agent>=0.1.0
   ```
2. Export `DAGTAB_API_KEY` in your MWAA `startup.sh`:
   ```sh
   #!/bin/sh
   export DAGTAB_API_KEY="your-api-key"
   ```

### Google Cloud Composer

```bash
gcloud composer environments update YOUR_ENV_NAME \
    --location YOUR_LOCATION \
    --update-pypi-package "dagtab-agent>=0.1.0" \
    --update-env-variables DAGTAB_API_KEY=your-api-key
```

### Astronomer (Astro)

Add `dagtab-agent` to `requirements.txt`, add `DAGTAB_API_KEY` to `.env` (or Astro UI Environment Variables), and run `astro dev restart`.

---

## Configuration Reference

| Variable | Required | Default | Description |
| --- | :---: | --- | --- |
| `DAGTAB_API_KEY` | Yes | — | Your DagTab API key. If unset, the plugin becomes a silent no-op. |
| `DAGTAB_API_URL` | No | `https://api.dagtab.com/api/v1/ingest` | Override full ingest endpoint URL. |
| `DAGTAB_BACKEND_URL` | No | — | Base backend URL used if `DAGTAB_API_URL` is unset (`/api/v1/ingest` is appended automatically). |

*(Legacy `EXPLAIN_IO_API_KEY`, `EXPLAIN_IO_API_URL`, and `EXPLAIN_IO_BACKEND_URL` variables continue to work automatically as fallbacks.)*

---

## Built-in Diagnostics

Verify configuration and backend connectivity directly from `airflow shell` without deploying a DAG:

```python
from dagtab_agent.client import diagnose
diagnose()
```

---

## Supported Operators & Attribution Modes

- **BigQuery & SQL Operators** — Automatically extracts BigQuery job IDs directly from XCom (`job_id` / `return_value`), supporting single jobs, fanout job lists, mapped tasks, and BigQuery Editions `LOAD` / `COPY` / `EXPORT` jobs (including `GCSToBigQueryOperator`, `BigQueryToGCSOperator`, and `BigQueryInsertJobOperator`).
- **`PythonOperator` & `BashOperator`** — Detects BigQuery usage from operator hints (callable names/docstrings/references, `bash_command`, connection IDs, and task metadata), captures returned job IDs when available, and falls back to bounded task-window scanning with principal resolution when jobs are executed indirectly (e.g., `google.cloud.bigquery` client calls or `bq` CLI commands).
- **dbt, Cosmos & Containers** — Captures dbt model metadata and task-window scans for `Dbt*`, `Cosmos*`, `KubernetesPodOperator`, `GKEStartPodOperator`, and `DockerOperator` tasks.

---

## dbt Support (Recommended Configuration)

Because `dbt` executes queries externally, configure `dbt_project.yml` so `dbt-bigquery` attaches Airflow context as BigQuery job labels:

```yaml
# dbt_project.yml
query-comment:
  job-label: true
  comment: |
    {
      "airflow_dag_id": "{{ env_var('AIRFLOW_CTX_DAG_ID', '') | lower | replace('.', '_') | replace(' ', '_') | replace('/', '_') | truncate(63, True, '') }}",
      "airflow_task_id": "{{ env_var('AIRFLOW_CTX_TASK_ID', '') | lower | replace('.', '_') | replace(' ', '_') | replace('/', '_') | truncate(63, True, '') }}",
      "node_id": "{{ (node.unique_id if node else '') | lower | replace('.', '_') | replace(' ', '_') | replace('/', '_') | truncate(63, True, '') }}"
    }
```

For containerized dbt operators, forward the Airflow context env vars into the container:

```python
# KubernetesPodOperator / GKEStartPodOperator
env_vars={
    "AIRFLOW_CTX_DAG_ID": "{{ dag.dag_id }}",
    "AIRFLOW_CTX_TASK_ID": "{{ task.task_id }}",
}

# DockerOperator
environment={
    "AIRFLOW_CTX_DAG_ID": "{{ dag.dag_id }}",
    "AIRFLOW_CTX_TASK_ID": "{{ task.task_id }}",
}
```

---

## License

[MIT](LICENSE)
