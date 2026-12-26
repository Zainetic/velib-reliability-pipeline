"""Static validation tests for Airflow 3.4 DAG and Docker Compose configuration."""

from __future__ import annotations

import ast
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DAG_PATH = REPO_ROOT / "airflow" / "dags" / "velib_pipeline_dag.py"
COMPOSE_PATH = REPO_ROOT / "airflow" / "docker-compose.yml"


def test_dag_file_parses_and_defines_expected_config_and_tasks() -> None:
    source = DAG_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_PATH))

    func_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    expected_tasks = {
        "sync_and_load_velib",
        "extract_weather_and_holidays",
        "dbt_build",
        "verify_reconciliation",
        "export_marts",
    }
    assert expected_tasks.issubset(func_names)

    # Confirm modern Airflow 3 SDK import and key safety settings
    assert "from airflow.sdk import" in source
    assert 'dag_id="velib_reliability_pipeline"' in source
    assert 'schedule="@daily"' in source
    assert "catchup=True" in source
    assert "max_active_runs=1" in source
    assert '"retries": 2' in source
    assert '"pool": "duckdb_single_writer"' in source


def test_docker_compose_uses_minimal_local_executor_and_postgres() -> None:
    data = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    services = data["services"]

    assert "postgres" in services
    assert services["postgres"]["image"] == "postgres:16"
    assert "redis" not in services
    assert "celery" not in str(services).lower()

    common_env = data["x-airflow-common"]["environment"]
    assert common_env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    assert common_env["AIRFLOW__CORE__LOAD_EXAMPLES"] == "false"
    assert "airflow-apiserver" in services
    assert "airflow-dag-processor" in services
    assert "airflow-scheduler" in services
