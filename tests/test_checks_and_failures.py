"""Hardening tests: deliberately bad inputs, quality gate breaches, alerts, and dbt e2e."""

from __future__ import annotations

import gzip
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from velib_pipeline import checks
from velib_pipeline.extract_context import extract_and_load_holidays, extract_and_load_weather
from velib_pipeline.load_duckdb import load_raw_directory
from velib_pipeline.schemas import SchemaDriftError

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = REPO_ROOT / "dbt"
BASE_EPOCH = 1798229700  # 2026-12-25T20:15:00Z


def _find_dbt_executable() -> str:
    candidate = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if candidate.exists():
        return str(candidate)
    found = shutil.which("dbt")
    if found:
        return found
    raise RuntimeError("Could not locate 'dbt' executable in environment")


def _status_station(
    station_id: int,
    last_reported: int,
    *,
    bikes: int = 4,
    mech: int = 2,
    ebike: int = 2,
    docks: int = 16,
    is_installed: int = 1,
) -> dict[str, Any]:
    return {
        "station_id": station_id,
        "stationCode": str(16000 + station_id),
        "num_bikes_available": bikes,
        "numBikesAvailable": bikes,
        "num_bikes_available_types": [{"mechanical": mech}, {"ebike": ebike}],
        "num_docks_available": docks,
        "numDocksAvailable": docks,
        "is_installed": is_installed,
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": last_reported,
        "station_opening_hours": None,
    }


def _info_station(station_id: int, capacity: int = 20) -> dict[str, Any]:
    return {
        "station_id": station_id,
        "stationCode": str(16000 + station_id),
        "name": f"Station {station_id}",
        "lat": 48.8566 + (station_id * 0.0001),
        "lon": 2.3522 + (station_id * 0.0001),
        "capacity": capacity,
        "rental_methods": ["CREDITCARD"],
        "station_opening_hours": None,
    }


def _write_gz(raw_dir: Path, feed_name: str, epoch: int, stations: list[dict[str, Any]]) -> Path:
    ts = datetime.fromtimestamp(epoch, tz=UTC)
    dt_part = ts.strftime("%Y-%m-%d")
    stamp = ts.strftime("%Y%m%dT%H%M%SZ")
    path = raw_dir / "raw" / feed_name / f"dt={dt_part}" / f"{feed_name}_{stamp}.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        {"lastUpdatedOther": epoch, "ttl": 3600, "data": {"stations": stations}}
    ).encode("utf-8")
    path.write_bytes(gzip.compress(payload))
    return path


def _build_fixture_warehouse(
    tmp_path: Path,
    slot_offsets_min: list[int],
    *,
    station_last_reported_lag_s: dict[int, int] | None = None,
) -> tuple[Path, int]:
    """Build a complete DuckDB warehouse with raw GBFS, weather, holidays, and dbt marts."""
    raw_dir = tmp_path / "raw_cache"
    db_path = tmp_path / "fixture.duckdb"
    lags = station_last_reported_lag_s or {1: 600, 2: 900}

    _write_gz(raw_dir, "station_information", BASE_EPOCH, [_info_station(1), _info_station(2)])
    latest_epoch = BASE_EPOCH
    for offset_min in slot_offsets_min:
        epoch = BASE_EPOCH + offset_min * 60
        latest_epoch = max(latest_epoch, epoch)
        stations = [
            _status_station(1, epoch - lags[1], bikes=4, mech=2, ebike=2, docks=16),
            _status_station(2, epoch - lags[2], bikes=0, mech=0, ebike=0, docks=20),
        ]
        _write_gz(raw_dir, "station_status", epoch, stations)

    load_raw_directory(raw_dir, db_path)

    weather_payload = json.dumps(
        {
            "latitude": 48.8566,
            "longitude": 2.3522,
            "timezone": "UTC",
            "hourly": {
                "time": ["2026-12-25T20:00", "2026-12-25T21:00"],
                "temperature_2m": [5.2, 4.9],
                "precipitation": [0.0, 0.2],
                "rain": [0.0, 0.2],
                "wind_speed_10m": [10.0, 12.0],
                "weather_code": [3, 61],
            },
        }
    ).encode("utf-8")
    extract_and_load_weather(
        db_path, date(2026, 12, 25), date(2026, 12, 25), fetcher=lambda _u: weather_payload
    )

    school_payload = json.dumps(
        {
            "total_count": 1,
            "results": [
                {
                    "description": "Vacances de Noël",
                    "population": "-",
                    "start_date": "2026-12-18T23:00:00+00:00",
                    "end_date": "2027-01-03T23:00:00+00:00",
                    "location": "Paris",
                    "zones": "Zone C",
                    "annee_scolaire": "2026-2027",
                }
            ],
        }
    ).encode("utf-8")

    def _holiday_fetcher(url: str) -> bytes:
        if "jours-feries/metropole/2026" in url:
            return json.dumps({"2026-12-25": "Jour de Noël"}).encode("utf-8")
        if "jours-feries/metropole/2027" in url:
            return json.dumps({"2027-01-01": "1er janvier"}).encode("utf-8")
        return school_payload

    extract_and_load_holidays(db_path, years=[2026, 2027], fetcher=_holiday_fetcher)

    dbt_bin = _find_dbt_executable()
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(db_path)
    result = subprocess.run(
        [
            dbt_bin,
            "build",
            "--project-dir",
            str(DBT_DIR),
            "--profiles-dir",
            str(DBT_DIR),
            "--target-path",
            str(tmp_path / "dbt_target"),
            "--log-path",
            str(tmp_path / "dbt_logs"),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"dbt build failed:\n{result.stdout}\n{result.stderr}"
    return db_path, latest_epoch


class FakeSNSClient:
    def __init__(self) -> None:
        self.published: list[dict[str, Any]] = []

    def publish(self, **kwargs: Any) -> dict[str, str]:
        self.published.append(kwargs)
        return {"MessageId": "msg-test-001"}


def test_end_to_end_healthy_fixture_passes_dbt_and_quality_checks(tmp_path: Path) -> None:
    db_path, latest_epoch = _build_fixture_warehouse(tmp_path, [0, 5, 10, 15, 20, 25])
    now_utc = datetime.fromtimestamp(latest_epoch + 120, tz=UTC)

    report = checks.run_quality_checks(
        db_path=db_path,
        min_coverage_pct=0.80,
        max_freshness_minutes=180,
        max_stale_station_pct=0.15,
        min_station_count=2,
        now_fn=lambda: now_utc,
    )

    assert report.passed is True
    assert {c.name: c.passed for c in report.checks} == {
        "raw_to_fact_reconciliation": True,
        "data_freshness": True,
        "interval_coverage": True,
        "stale_station_rate": True,
        "station_count_sanity": True,
    }


def test_deliberate_time_gap_is_explicit_and_breaches_coverage_alert(tmp_path: Path) -> None:
    # 10 expected slots (0..45 min), 4 deliberately missing -> 60% coverage < 80% threshold
    db_path, latest_epoch = _build_fixture_warehouse(tmp_path, [0, 5, 10, 35, 40, 45])
    now_utc = datetime.fromtimestamp(latest_epoch + 120, tz=UTC)
    fake_sns = FakeSNSClient()

    # Verify gaps are recorded explicitly and never forward-filled
    with duckdb.connect(str(db_path), read_only=True) as con:
        missing_rows = con.execute(
            """
            SELECT COUNT(*), SUM(CASE WHEN feed_last_updated_utc IS NULL THEN 1 ELSE 0 END)
            FROM intermediate.int_expected_intervals
            WHERE NOT is_observed
            """
        ).fetchone()
    assert missing_rows == (4, 4)

    with pytest.raises(checks.QualityCheckError, match="interval_coverage"):
        checks.run_quality_checks(
            db_path=db_path,
            min_coverage_pct=0.80,
            max_freshness_minutes=180,
            max_stale_station_pct=0.15,
            min_station_count=2,
            sns_topic_arn="arn:aws:sns:eu-north-1:000000000000:velib-test",
            sns_client=fake_sns,
            now_fn=lambda: now_utc,
        )

    assert len(fake_sns.published) == 1
    assert "interval_coverage" in fake_sns.published[0]["Message"]


def test_deliberate_stale_feed_and_stale_stations_caught(tmp_path: Path) -> None:
    db_path, latest_epoch = _build_fixture_warehouse(
        tmp_path,
        [0, 5, 10],
        station_last_reported_lag_s={1: 4 * 3600, 2: 600},  # 50% installed stale
    )
    now_utc = datetime.fromtimestamp(latest_epoch + 5 * 3600, tz=UTC)

    report = checks.run_quality_checks(
        db_path=db_path,
        min_coverage_pct=0.80,
        max_freshness_minutes=180,
        max_stale_station_pct=0.15,
        min_station_count=2,
        fail_on_error=False,
        now_fn=lambda: now_utc,
    )
    by_name = {c.name: c for c in report.checks}
    assert report.passed is False
    assert by_name["data_freshness"].passed is False
    assert by_name["stale_station_rate"].passed is False
    assert by_name["interval_coverage"].passed is True


def test_deliberate_duplicate_or_missing_fact_row_caught(tmp_path: Path) -> None:
    db_path, latest_epoch = _build_fixture_warehouse(tmp_path, [0, 5])
    now_utc = datetime.fromtimestamp(latest_epoch + 60, tz=UTC)

    # Duplicate one row directly in fact table
    with duckdb.connect(str(db_path)) as con:
        con.execute(
            """
            INSERT INTO marts.fct_station_availability
            SELECT * FROM marts.fct_station_availability LIMIT 1
            """
        )

    report = checks.run_quality_checks(
        db_path=db_path,
        min_station_count=2,
        fail_on_error=False,
        now_fn=lambda: now_utc,
    )
    rec = next(c for c in report.checks if c.name == "raw_to_fact_reconciliation")
    assert rec.passed is False
    assert rec.value["duplicate_keys"] == 1


def test_deliberate_station_drop_caught(tmp_path: Path) -> None:
    db_path, latest_epoch = _build_fixture_warehouse(tmp_path, [0, 5])
    now_utc = datetime.fromtimestamp(latest_epoch + 60, tz=UTC)

    report = checks.run_quality_checks(
        db_path=db_path,
        min_station_count=10,
        fail_on_error=False,
        now_fn=lambda: now_utc,
    )
    st = next(c for c in report.checks if c.name == "station_count_sanity")
    assert st.passed is False


@pytest.mark.parametrize(
    ("mutator", "expected_exc"),
    [
        ("renamed_field", SchemaDriftError),
        ("negative_bikes", SchemaDriftError),
        ("bike_type_mismatch", SchemaDriftError),
        ("corrupt_gzip", OSError),
    ],
)
def test_deliberate_bad_raw_inputs_rejected_before_db_write(
    tmp_path: Path, mutator: str, expected_exc: type[Exception]
) -> None:
    raw_dir = tmp_path / "bad_raw"
    db_path = tmp_path / "bad.duckdb"
    station = _status_station(1, BASE_EPOCH - 600)

    if mutator == "renamed_field":
        station["bikes_available"] = station.pop("num_bikes_available")
        _write_gz(raw_dir, "station_status", BASE_EPOCH, [station])
    elif mutator == "negative_bikes":
        station["num_bikes_available"] = -1
        station["numBikesAvailable"] = -1
        _write_gz(raw_dir, "station_status", BASE_EPOCH, [station])
    elif mutator == "bike_type_mismatch":
        station["num_bikes_available_types"] = [{"mechanical": 1}, {"ebike": 1}]
        _write_gz(raw_dir, "station_status", BASE_EPOCH, [station])
    else:
        bad_path = (
            raw_dir / "raw" / "station_status" / "dt=2026-12-25" / "station_status_bad.json.gz"
        )
        bad_path.parent.mkdir(parents=True, exist_ok=True)
        bad_path.write_bytes(b"not-a-valid-gzip-stream")

    with pytest.raises(expected_exc):
        load_raw_directory(raw_dir, db_path)

    with duckdb.connect(str(db_path)) as con:
        assert con.execute("SELECT COUNT(*) FROM raw.station_status").fetchone()[0] == 0
        assert con.execute("SELECT COUNT(*) FROM raw.ingestion_manifest").fetchone()[0] == 0


def test_cli_velib_check_exits_nonzero_on_breach(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path, _ = _build_fixture_warehouse(tmp_path, [0, 5])
    rc = checks.main(
        [
            "--db-path",
            str(db_path),
            "--min-station-count",
            "100",
            "--skip-freshness",
        ]
    )
    out = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert out["passed"] is False
    failed_names = [c["name"] for c in out["checks"] if not c["passed"]]
    assert failed_names == ["station_count_sanity"]
