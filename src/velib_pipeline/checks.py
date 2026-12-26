"""Automated quality gates (reconciliation, freshness, coverage, staleness) and alerting."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import duckdb

from velib_pipeline.config import Settings
from velib_pipeline.load_duckdb import reconcile_raw_counts

logger = logging.getLogger(__name__)


class QualityCheckError(RuntimeError):
    """Raised when one or more automated warehouse quality gates fail."""


@dataclass(frozen=True)
class CheckResult:
    """Result of a single warehouse quality check."""

    name: str
    passed: bool
    value: Any
    threshold: Any
    detail: str


@dataclass(frozen=True)
class QualityReport:
    """Aggregated quality check report for a DuckDB warehouse."""

    db_path: str
    checked_at_utc: str
    passed: bool
    checks: list[CheckResult]

    def to_dict(self) -> dict[str, Any]:
        return {
            "db_path": self.db_path,
            "checked_at_utc": self.checked_at_utc,
            "passed": self.passed,
            "checks": [asdict(c) for c in self.checks],
        }


def notify_sns_alert(
    report: QualityReport,
    topic_arn: str,
    *,
    profile: str | None = None,
    region: str = "eu-north-1",
    sns_client: Any | None = None,
) -> dict[str, Any] | None:
    """Publish a structured alert to SNS when ``report.passed`` is False."""
    if not topic_arn or report.passed:
        return None

    client = sns_client
    if client is None:
        session = boto3.Session(profile_name=profile, region_name=region)
        client = session.client("sns")

    failed = [asdict(c) for c in report.checks if not c.passed]
    message = json.dumps(
        {
            "event": "quality_check_failed",
            "checked_at_utc": report.checked_at_utc,
            "db_path": report.db_path,
            "failed_checks": failed,
        },
        indent=2,
    )
    response = client.publish(
        TopicArn=topic_arn,
        Subject="[ALERT] Velib pipeline quality check failed",
        Message=message,
    )
    return {"message_id": response.get("MessageId"), "failed_count": len(failed)}


def _check_reconciliation(con: duckdb.DuckDBPyConnection) -> CheckResult:
    issues: list[str] = []
    manifest_detail: dict[str, Any] = {}
    try:
        manifest_detail = reconcile_raw_counts(con)
    except RuntimeError as exc:
        issues.append(str(exc))

    raw_status_n = int(con.execute("SELECT COUNT(*) FROM raw.station_status").fetchone()[0])
    fact_n = int(con.execute("SELECT COUNT(*) FROM marts.fct_station_availability").fetchone()[0])
    dup_n = int(
        con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT station_id, feed_last_updated_utc
                FROM marts.fct_station_availability
                GROUP BY 1, 2
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    )

    if raw_status_n != fact_n:
        issues.append(f"raw.station_status ({raw_status_n}) != fct ({fact_n})")
    if dup_n > 0:
        issues.append(f"{dup_n} duplicate (station_id, feed_last_updated_utc) keys in fact table")

    passed = len(issues) == 0
    detail = (
        "All manifest, raw-to-fact, and uniqueness checks passed." if passed else "; ".join(issues)
    )
    return CheckResult(
        name="raw_to_fact_reconciliation",
        passed=passed,
        value={
            "raw_station_status": raw_status_n,
            "fct_station_availability": fact_n,
            "duplicate_keys": dup_n,
            "manifest": manifest_detail,
        },
        threshold={"raw_equals_fact": True, "duplicate_keys": 0},
        detail=detail,
    )


def _check_freshness(
    con: duckdb.DuckDBPyConnection,
    now_utc: datetime,
    max_freshness_minutes: int,
    *,
    enabled: bool,
) -> CheckResult:
    if not enabled:
        return CheckResult(
            name="data_freshness",
            passed=True,
            value=None,
            threshold=max_freshness_minutes,
            detail="Skipped (historical backfill mode).",
        )

    latest_ts = con.execute(
        "SELECT MAX(feed_last_updated_utc) FROM marts.fct_station_availability"
    ).fetchone()[0]
    if latest_ts is None:
        return CheckResult(
            name="data_freshness",
            passed=False,
            value=None,
            threshold=max_freshness_minutes,
            detail="No rows found in marts.fct_station_availability.",
        )

    if latest_ts.tzinfo is None:
        latest_ts = latest_ts.replace(tzinfo=UTC)
    age_minutes = round((now_utc - latest_ts.astimezone(UTC)).total_seconds() / 60.0, 2)
    passed = age_minutes <= max_freshness_minutes
    detail = (
        f"Latest snapshot is {age_minutes:.2f} min old "
        f"(limit {max_freshness_minutes} min, max_ts={latest_ts.astimezone(UTC).isoformat()})."
    )
    return CheckResult(
        name="data_freshness",
        passed=passed,
        value=age_minutes,
        threshold=max_freshness_minutes,
        detail=detail,
    )


def _check_coverage(con: duckdb.DuckDBPyConnection, min_coverage_pct: float) -> CheckResult:
    row = con.execute(
        """
        SELECT
            COUNT(*)::BIGINT,
            COALESCE(SUM(CASE WHEN is_observed THEN 1 ELSE 0 END), 0)::BIGINT,
            COALESCE(SUM(CASE WHEN NOT is_observed THEN 1 ELSE 0 END), 0)::BIGINT
        FROM intermediate.int_expected_intervals
        """
    ).fetchone()
    expected = int(row[0] or 0)
    observed = int(row[1] or 0)
    missing = int(row[2] or 0)
    coverage_pct = round(observed / expected, 4) if expected > 0 else 0.0

    missing_samples: list[str] = []
    if missing > 0:
        sample_rows = con.execute(
            """
            SELECT slot_utc
            FROM intermediate.int_expected_intervals
            WHERE NOT is_observed
            ORDER BY slot_utc
            LIMIT 10
            """
        ).fetchall()
        missing_samples = [
            ts[0].astimezone(UTC).isoformat() if ts[0].tzinfo else str(ts[0]) for ts in sample_rows
        ]

    passed = expected > 0 and coverage_pct >= min_coverage_pct
    detail = (
        f"{observed}/{expected} 5-min slots observed ({coverage_pct * 100:.2f}%, "
        f"missing={missing}, min={min_coverage_pct * 100:.1f}%)."
    )
    if missing_samples:
        detail += f" Sample missing UTC slots: {missing_samples}"

    return CheckResult(
        name="interval_coverage",
        passed=passed,
        value={
            "coverage_pct": coverage_pct,
            "expected_slots": expected,
            "observed_slots": observed,
            "missing_slots": missing,
            "missing_samples_utc": missing_samples,
        },
        threshold=min_coverage_pct,
        detail=detail,
    )


def _check_stale_rate(con: duckdb.DuckDBPyConnection, max_stale_station_pct: float) -> CheckResult:
    row = con.execute(
        """
        SELECT
            COUNT(*)::BIGINT,
            AVG(CASE WHEN is_stale THEN 1.0 ELSE 0.0 END)
        FROM marts.fct_station_availability
        WHERE is_installed
        """
    ).fetchone()
    installed_n = int(row[0] or 0)
    stale_pct = round(float(row[1]), 4) if row[1] is not None else None
    passed = installed_n > 0 and stale_pct is not None and stale_pct <= max_stale_station_pct
    if stale_pct is None:
        detail = "No installed station rows found in marts.fct_station_availability."
    else:
        detail = (
            f"Installed stale rate is {stale_pct * 100:.2f}% over {installed_n:,} rows "
            f"(limit {max_stale_station_pct * 100:.2f}%)."
        )
    return CheckResult(
        name="stale_station_rate",
        passed=passed,
        value=stale_pct,
        threshold=max_stale_station_pct,
        detail=detail,
    )


def _check_station_count(con: duckdb.DuckDBPyConnection, min_station_count: int) -> CheckResult:
    dim_count = int(con.execute("SELECT COUNT(*) FROM marts.dim_station").fetchone()[0])
    latest_row = con.execute(
        """
        SELECT stations_observed
        FROM intermediate.int_expected_intervals
        WHERE is_observed
        ORDER BY slot_utc DESC
        LIMIT 1
        """
    ).fetchone()
    latest_observed = int(latest_row[0]) if latest_row and latest_row[0] is not None else 0
    passed = dim_count >= min_station_count and latest_observed >= min_station_count
    detail = (
        f"dim_station={dim_count}, latest_snapshot_stations={latest_observed} "
        f"(min={min_station_count})."
    )
    return CheckResult(
        name="station_count_sanity",
        passed=passed,
        value={"dim_station_count": dim_count, "latest_snapshot_stations": latest_observed},
        threshold=min_station_count,
        detail=detail,
    )


def run_quality_checks(
    db_path: Path,
    *,
    min_coverage_pct: float = 0.80,
    max_freshness_minutes: int = 180,
    max_stale_station_pct: float = 0.15,
    min_station_count: int = 1000,
    check_freshness: bool = True,
    fail_on_error: bool = True,
    sns_topic_arn: str = "",
    aws_profile: str | None = "velib",
    aws_region: str = "eu-north-1",
    now_fn: Callable[[], datetime] = lambda: datetime.now(tz=UTC),
    sns_client: Any | None = None,
) -> QualityReport:
    """Run all warehouse quality gates and optionally publish SNS alert on breach."""
    now_utc = now_fn()
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=UTC)
    now_utc = now_utc.astimezone(UTC)

    with duckdb.connect(str(db_path), read_only=True) as con:
        checks = [
            _check_reconciliation(con),
            _check_freshness(con, now_utc, max_freshness_minutes, enabled=check_freshness),
            _check_coverage(con, min_coverage_pct),
            _check_stale_rate(con, max_stale_station_pct),
            _check_station_count(con, min_station_count),
        ]

    passed = all(c.passed for c in checks)
    report = QualityReport(
        db_path=str(db_path),
        checked_at_utc=now_utc.isoformat(),
        passed=passed,
        checks=checks,
    )

    if not passed:
        failed_summary = "; ".join(f"{c.name}: {c.detail}" for c in checks if not c.passed)
        logger.error("ALERT: Quality gate breach detected — %s", failed_summary)
        if sns_topic_arn or sns_client is not None:
            notify_sns_alert(
                report,
                sns_topic_arn or "arn:aws:sns:eu-north-1:000000000000:unused",
                profile=aws_profile,
                region=aws_region,
                sns_client=sns_client,
            )
        if fail_on_error:
            raise QualityCheckError(f"Quality checks failed: {failed_summary}")

    return report


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(
        description="Run coverage, freshness, staleness, and reconciliation checks on DuckDB."
    )
    parser.add_argument("--db-path", type=Path, default=settings.duckdb_path)
    parser.add_argument("--min-coverage-pct", type=float, default=settings.min_coverage_pct)
    parser.add_argument("--max-freshness-minutes", type=int, default=settings.max_freshness_minutes)
    parser.add_argument(
        "--max-stale-station-pct", type=float, default=settings.max_stale_station_pct
    )
    parser.add_argument("--min-station-count", type=int, default=settings.min_station_count)
    parser.add_argument("--skip-freshness", action="store_true")
    parser.add_argument("--sns-topic-arn", type=str, default=settings.alert_sns_topic_arn)
    parser.add_argument("--profile", type=str, default=settings.aws_profile)
    parser.add_argument("--region", type=str, default=settings.aws_region)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``velib-check``."""
    args = _parse_args(argv)
    report = run_quality_checks(
        db_path=args.db_path,
        min_coverage_pct=args.min_coverage_pct,
        max_freshness_minutes=args.max_freshness_minutes,
        max_stale_station_pct=args.max_stale_station_pct,
        min_station_count=args.min_station_count,
        check_freshness=not args.skip_freshness,
        fail_on_error=False,
        sns_topic_arn=args.sns_topic_arn,
        aws_profile=args.profile,
        aws_region=args.region,
    )
    print(json.dumps(report.to_dict(), indent=2))
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
