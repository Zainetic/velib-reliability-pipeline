"""Daily Airflow 3.4 DAG orchestrating the Vélib’ Station Reliability Pipeline.

Uses Airflow's ``LocalExecutor`` with ``max_active_runs=1`` and a 1-slot pool
(``duckdb_single_writer``) so DuckDB never encounters concurrent write locks
during catch-up or backfill runs.
"""

from __future__ import annotations

import logging
import os
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pendulum
from airflow.sdk import dag, get_current_context, task

from velib_pipeline.checks import run_quality_checks
from velib_pipeline.config import Settings
from velib_pipeline.export_marts import export_marts_to_parquet
from velib_pipeline.extract_context import (
    extract_and_load_holidays,
    extract_and_load_weather,
)
from velib_pipeline.load_duckdb import (
    load_raw_directory,
    sync_s3_raw,
)

logger = logging.getLogger(__name__)


def _target_date():
    ctx = get_current_context()
    logical_dt = ctx.get("data_interval_start") or ctx["logical_date"]
    return logical_dt.date()


@dag(
    dag_id="velib_reliability_pipeline",
    description="Sync Vélib’ S3 snapshots, fetch weather/holidays, load DuckDB, run dbt & verify.",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 25, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "velib-pipeline",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "pool": "duckdb_single_writer",
    },
    tags=["velib", "duckdb", "dbt"],
)
def velib_reliability_pipeline() -> None:
    @task
    def sync_and_load_velib() -> dict[str, Any]:
        target_day = _target_date()
        bucket = os.environ["VELIB_S3_BUCKET"]
        profile = os.environ.get("AWS_PROFILE", "velib")
        region = os.environ.get("AWS_REGION", "eu-north-1")
        raw_dir = Path(os.environ.get("RAW_LOCAL_DIR", "/opt/airflow/project/data/raw"))
        db_path = Path(os.environ.get("DUCKDB_PATH", "/opt/airflow/project/data/velib.duckdb"))

        sync_res = sync_s3_raw(
            bucket=bucket,
            raw_local_dir=raw_dir,
            profile=profile,
            region=region,
            date_from=target_day,
            date_to=target_day,
        )
        load_res = load_raw_directory(
            raw_local_dir=raw_dir,
            db_path=db_path,
            date_from=target_day,
            date_to=target_day,
        )
        summary = {
            "date": target_day.isoformat(),
            "sync_listed": sync_res.listed,
            "sync_downloaded": sync_res.downloaded,
            "sync_skipped": sync_res.skipped,
            "files_loaded": load_res.files_loaded,
            "files_skipped": load_res.files_skipped,
            "rows_loaded_by_feed": load_res.rows_loaded_by_feed,
        }
        logger.info("Velib sync/load summary: %s", summary)
        return summary

    @task
    def extract_weather_and_holidays(_load_summary: dict[str, Any]) -> dict[str, Any]:
        target_day = _target_date()
        raw_dir = Path(os.environ.get("RAW_LOCAL_DIR", "/opt/airflow/project/data/raw"))
        db_path = Path(os.environ.get("DUCKDB_PATH", "/opt/airflow/project/data/velib.duckdb"))

        weather_res = extract_and_load_weather(
            db_path=db_path,
            date_from=target_day,
            date_to=target_day,
            raw_local_dir=raw_dir,
        )
        years = sorted(
            {target_day.year, target_day.year + 1} if target_day.month == 12 else {target_day.year}
        )
        holidays_res = extract_and_load_holidays(
            db_path=db_path,
            years=years,
            raw_local_dir=raw_dir,
        )
        summary = {"weather": weather_res, "holidays": holidays_res}
        logger.info("Context extraction summary: %s", summary)
        return summary

    @task
    def dbt_build(_context_summary: dict[str, Any]) -> str:
        dbt_project_dir = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/project/dbt")
        dbt_profiles_dir = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/project/dbt")
        duckdb_path = os.environ.get("DUCKDB_PATH", "/opt/airflow/project/data/velib.duckdb")

        env = os.environ.copy()
        env["DUCKDB_PATH"] = duckdb_path

        default_dbt = "/opt/dbt-venv/bin/dbt"
        dbt_exec = os.environ.get("DBT_EXECUTABLE") or (
            default_dbt if Path(default_dbt).exists() else "dbt"
        )

        cmd = [
            dbt_exec,
            "build",
            "--project-dir",
            dbt_project_dir,
            "--profiles-dir",
            dbt_profiles_dir,
        ]
        result = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
        logger.info("dbt stdout:\n%s", result.stdout)
        if result.returncode != 0:
            logger.error("dbt stderr:\n%s", result.stderr)
            raise RuntimeError(f"dbt build failed with exit code {result.returncode}")
        return f"dbt build succeeded for {_target_date().isoformat()}"

    @task
    def verify_reconciliation(_dbt_status: str) -> dict[str, Any]:
        settings = Settings.from_env(load_dotenv_file=False)
        target_day = _target_date()
        db_path = Path(os.environ.get("DUCKDB_PATH", str(settings.duckdb_path)))
        is_current_day = target_day >= datetime.now(tz=UTC).date()

        report = run_quality_checks(
            db_path=db_path,
            min_coverage_pct=settings.min_coverage_pct,
            max_freshness_minutes=settings.max_freshness_minutes,
            max_stale_station_pct=settings.max_stale_station_pct,
            min_station_count=settings.min_station_count,
            check_freshness=is_current_day,
            fail_on_error=True,
            sns_topic_arn=settings.alert_sns_topic_arn,
            aws_profile=settings.aws_profile,
            aws_region=settings.aws_region,
        )
        summary = report.to_dict()
        logger.info("Verification summary: %s", summary)
        return summary

    @task
    def export_marts(_quality_summary: dict[str, Any]) -> dict[str, Any]:
        settings = Settings.from_env(load_dotenv_file=False)
        db_path = Path(os.environ.get("DUCKDB_PATH", str(settings.duckdb_path)))
        export_dir = Path(os.environ.get("EXPORT_DIR", str(settings.export_dir)))
        manifest = export_marts_to_parquet(db_path=db_path, export_dir=export_dir)
        logger.info("Exported %d Parquet marts to %s", len(manifest["tables"]), export_dir)
        return manifest

    loaded = sync_and_load_velib()
    context_done = extract_weather_and_holidays(loaded)
    dbt_done = dbt_build(context_done)
    verified = verify_reconciliation(dbt_done)
    export_marts(verified)


velib_reliability_pipeline()
