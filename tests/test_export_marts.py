"""Integration tests for ZSTD Parquet mart export and manifest reconciliation."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from tests.test_checks_and_failures import _build_fixture_warehouse
from velib_pipeline.export_marts import EXPORT_TABLES, export_marts_to_parquet
from velib_pipeline.export_marts import main as export_main


def test_export_marts_writes_reconciled_parquet_and_manifest(tmp_path: Path) -> None:
    db_path, _ = _build_fixture_warehouse(tmp_path, [0, 5, 10, 15])
    export_dir = tmp_path / "exports"

    manifest = export_marts_to_parquet(db_path, export_dir)

    assert len(manifest["tables"]) == len(EXPORT_TABLES)
    assert manifest["coverage_summary"]["expected_slots"] == 4
    assert manifest["coverage_summary"]["observed_slots"] == 4
    assert manifest["coverage_summary"]["missing_slots"] == 0
    assert manifest["station_exclusion_summary"] == {"included": 2}
    assert len(manifest["attributions"]) == 4

    manifest_path = export_dir / "export_manifest.json"
    assert manifest_path.exists()
    parsed = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert len(parsed["tables"]) == len(EXPORT_TABLES)

    with duckdb.connect(str(db_path), read_only=True) as con:
        for entry in manifest["tables"]:
            pq_path = export_dir / entry["parquet_file"]
            assert pq_path.exists()
            assert entry["file_size_bytes"] > 0
            pq_rows = int(
                con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(pq_path)]).fetchone()[0]
            )
            db_rows = int(con.execute(f"SELECT COUNT(*) FROM {entry['table']}").fetchone()[0])
            assert pq_rows == db_rows == entry["row_count"]


def test_export_marts_cli_exits_zero(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db_path, _ = _build_fixture_warehouse(tmp_path, [0, 5])
    export_dir = tmp_path / "cli_exports"

    rc = export_main(["--db-path", str(db_path), "--export-dir", str(export_dir)])
    assert rc == 0

    out = json.loads(capsys.readouterr().out)
    assert len(out["tables"]) == len(EXPORT_TABLES)
    assert (export_dir / "export_manifest.json").exists()
