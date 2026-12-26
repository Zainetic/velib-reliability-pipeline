"""Typed configuration loaded from environment variables and optional ``.env``."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    """Pipeline runtime configuration with safe non-secret defaults."""

    aws_profile: str = "velib"
    aws_region: str = "eu-north-1"
    s3_bucket: str = ""
    raw_local_dir: Path = Path("data/raw")
    duckdb_path: Path = Path("data/velib.duckdb")
    export_dir: Path = Path("data/exports")
    stale_threshold_minutes: int = 120
    min_coverage_pct: float = 0.80
    max_freshness_minutes: int = 180
    max_stale_station_pct: float = 0.15
    min_station_count: int = 1000
    alert_sns_topic_arn: str = ""
    rush_morning_start: str = "07:00"
    rush_morning_end: str = "10:00"
    rush_evening_start: str = "17:00"
    rush_evening_end: str = "20:00"

    @classmethod
    def from_env(cls, *, load_dotenv_file: bool = True) -> Settings:
        """Build settings from environment variables (loading ``.env`` if present)."""
        if load_dotenv_file:
            load_dotenv(override=False)

        return cls(
            aws_profile=os.environ.get("AWS_PROFILE", cls.aws_profile),
            aws_region=os.environ.get("AWS_REGION", cls.aws_region),
            s3_bucket=os.environ.get("VELIB_S3_BUCKET", cls.s3_bucket),
            raw_local_dir=Path(os.environ.get("RAW_LOCAL_DIR", str(cls.raw_local_dir))),
            duckdb_path=Path(os.environ.get("DUCKDB_PATH", str(cls.duckdb_path))),
            export_dir=Path(os.environ.get("EXPORT_DIR", str(cls.export_dir))),
            stale_threshold_minutes=int(
                os.environ.get("STALE_THRESHOLD_MINUTES", str(cls.stale_threshold_minutes))
            ),
            min_coverage_pct=float(os.environ.get("MIN_COVERAGE_PCT", str(cls.min_coverage_pct))),
            max_freshness_minutes=int(
                os.environ.get("MAX_FRESHNESS_MINUTES", str(cls.max_freshness_minutes))
            ),
            max_stale_station_pct=float(
                os.environ.get("MAX_STALE_STATION_PCT", str(cls.max_stale_station_pct))
            ),
            min_station_count=int(os.environ.get("MIN_STATION_COUNT", str(cls.min_station_count))),
            alert_sns_topic_arn=os.environ.get("ALERT_SNS_TOPIC_ARN", cls.alert_sns_topic_arn),
            rush_morning_start=os.environ.get("RUSH_MORNING_START", cls.rush_morning_start),
            rush_morning_end=os.environ.get("RUSH_MORNING_END", cls.rush_morning_end),
            rush_evening_start=os.environ.get("RUSH_EVENING_START", cls.rush_evening_start),
            rush_evening_end=os.environ.get("RUSH_EVENING_END", cls.rush_evening_end),
        )
