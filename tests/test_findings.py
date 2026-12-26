"""Integration test for the reproducible Phase 6 findings metrics script."""

from __future__ import annotations

from pathlib import Path

from scripts.generate_findings_metrics import generate_findings_report
from tests.test_checks_and_failures import _build_fixture_warehouse
from velib_pipeline.export_marts import export_marts_to_parquet


def test_generate_findings_report_returns_all_sections(tmp_path: Path) -> None:
    db_path, _ = _build_fixture_warehouse(tmp_path, [0, 5, 10, 15])
    export_dir = tmp_path / "exports"
    export_marts_to_parquet(db_path, export_dir)

    report = generate_findings_report(db_path, export_dir / "parquet")

    expected_keys = {
        "generated_at_utc",
        "Q1_NETWORK_OVERVIEW",
        "Q2_STATION_EXCLUSIONS",
        "Q3_TOP_PRIORITY_STATIONS",
        "Q4_EMPTY_VS_FULL_SPLIT",
        "Q5_HOURLY_PATTERNS",
        "Q6_WEATHER_ASSOCIATIONS",
        "Q7_COVERAGE_AND_CAPACITY_DIAGNOSTICS",
        "Q8_LAST_REPORTED_LAG",
    }
    assert expected_keys.issubset(report.keys())
    assert report["Q1_NETWORK_OVERVIEW"]["overall"]["observed_slots"] == 4
    assert report["Q2_STATION_EXCLUSIONS"] == [{"exclusion_reason": "included", "station_count": 2}]
    assert len(report["Q3_TOP_PRIORITY_STATIONS"]) == 2
    assert report["Q4_EMPTY_VS_FULL_SPLIT"]["eligible_stations"] == 2
    assert report["Q7_COVERAGE_AND_CAPACITY_DIAGNOSTICS"]["intervals"]["coverage_pct"] == 1.0
    assert report["Q8_LAST_REPORTED_LAG"]["installed_rows"] == 8
