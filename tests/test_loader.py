"""Offline unit and integration tests for GBFS schema validation and DuckDB loader."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from velib_pipeline.load_duckdb import load_raw_directory, reconcile_raw_counts
from velib_pipeline.schemas import (
    SchemaDriftError,
    parse_station_information,
    parse_station_status,
)

EPOCH_1 = 1798229700  # 2026-12-25T20:15:00Z
EPOCH_2 = 1798230000  # 2026-12-25T20:20:00Z


def _status_station(station_id: int = 1001, bikes: int = 5, mech: int = 3, ebike: int = 2) -> dict:
    return {
        "station_id": station_id,
        "stationCode": "16107",
        "num_bikes_available": bikes,
        "numBikesAvailable": bikes,
        "num_bikes_available_types": [{"mechanical": mech}, {"ebike": ebike}],
        "num_docks_available": 10,
        "numDocksAvailable": 10,
        "is_installed": 1,
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": EPOCH_1 - 900,
        "station_opening_hours": None,
    }


def _info_station(station_id: int = 1001, capacity: int = 20) -> dict:
    return {
        "station_id": station_id,
        "stationCode": "16107",
        "name": "Benjamin Godard - Victor Hugo",
        "lat": 48.865983,
        "lon": 2.275725,
        "capacity": capacity,
        "rental_methods": ["CREDITCARD"],
        "station_opening_hours": None,
    }


def _write_gz_snapshot(
    raw_dir: Path, feed_name: str, dt_str: str, stamp: str, last_updated: int, stations: list[dict]
) -> Path:
    path = raw_dir / "raw" / feed_name / f"dt={dt_str}" / f"{feed_name}_{stamp}.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        {"lastUpdatedOther": last_updated, "ttl": 3600, "data": {"stations": stations}}
    )
    path.write_bytes(gzip.compress(payload.encode("utf-8")))
    return path


def test_parse_station_status_happy_path() -> None:
    payload = json.dumps(
        {
            "lastUpdatedOther": EPOCH_1,
            "data": {
                "stations": [
                    _status_station(1001),
                    _status_station(1002, bikes=0, mech=0, ebike=0),
                ]
            },
        }
    ).encode("utf-8")
    parsed = parse_station_status(
        payload, "raw/station_status/dt=2026-12-25/station_status_20261225T201500Z.json.gz"
    )
    assert parsed.feed_name == "station_status"
    assert len(parsed.rows) == 2
    assert parsed.rows[0]["num_mechanical_available"] == 3
    assert parsed.rows[0]["num_ebike_available"] == 2
    assert parsed.rows[1]["station_id"] == 1002


def test_parse_station_status_rejects_missing_or_renamed_field() -> None:
    station = _status_station()
    del station["num_bikes_available"]
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": [station]}}).encode()
    with pytest.raises(SchemaDriftError, match="missing required keys"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_status_rejects_bool_as_int() -> None:
    station = _status_station()
    station["num_bikes_available"] = True
    station["numBikesAvailable"] = True
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": [station]}}).encode()
    with pytest.raises(SchemaDriftError, match="must be int"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_status_rejects_duplicate_station_id() -> None:
    payload = json.dumps(
        {
            "lastUpdatedOther": EPOCH_1,
            "data": {"stations": [_status_station(1001), _status_station(1001)]},
        }
    ).encode()
    with pytest.raises(SchemaDriftError, match="duplicate station_id"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_status_rejects_camel_snake_mismatch() -> None:
    station = _status_station()
    station["numBikesAvailable"] = 99
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": [station]}}).encode()
    with pytest.raises(SchemaDriftError, match="numBikesAvailable"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_status_rejects_missing_bike_type_key() -> None:
    station = _status_station()
    station["num_bikes_available_types"] = [{"mechanical": 5}]
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": [station]}}).encode()
    with pytest.raises(SchemaDriftError, match="missing required bike type key"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_status_rejects_empty_stations() -> None:
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": []}}).encode()
    with pytest.raises(SchemaDriftError, match="non-empty list"):
        parse_station_status(payload, "raw/station_status/dt=2026-12-25/test.json.gz")


def test_parse_station_information_handles_missing_rental_methods() -> None:
    station = _info_station()
    del station["rental_methods"]
    payload = json.dumps({"lastUpdatedOther": EPOCH_1, "data": {"stations": [station]}}).encode()
    parsed = parse_station_information(
        payload, "raw/station_information/dt=2026-12-25/test.json.gz"
    )
    assert len(parsed.rows) == 1
    assert parsed.rows[0]["has_credit_card_terminal"] is False


def test_incremental_load_idempotency_and_rebuild(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw_cache"
    db_path = tmp_path / "velib.duckdb"

    _write_gz_snapshot(
        raw_dir,
        "station_status",
        "2026-12-25",
        "20261225T201500Z",
        EPOCH_1,
        [_status_station(1001), _status_station(1002)],
    )
    _write_gz_snapshot(
        raw_dir,
        "station_information",
        "2026-12-25",
        "20261225T201500Z",
        EPOCH_1,
        [_info_station(1001), _info_station(1002)],
    )

    first = load_raw_directory(raw_dir, db_path)
    assert first.files_loaded == 2
    assert first.files_skipped == 0
    assert first.rows_loaded_by_feed == {"station_status": 2, "station_information": 2}
    assert first.reconciliation["station_status"]["matched"] is True

    # Second run skips everything
    second = load_raw_directory(raw_dir, db_path)
    assert second.files_loaded == 0
    assert second.files_skipped == 2

    # Adding one new snapshot loads only the new file
    _write_gz_snapshot(
        raw_dir,
        "station_status",
        "2026-12-25",
        "20261225T202000Z",
        EPOCH_2,
        [_status_station(1001, bikes=4, mech=2, ebike=2), _status_station(1002)],
    )
    third = load_raw_directory(raw_dir, db_path)
    assert third.files_loaded == 1
    assert third.files_skipped == 2
    assert third.rows_loaded_by_feed == {"station_status": 2, "station_information": 0}
    assert third.reconciliation["station_status"]["table_row_count"] == 4

    # Rebuild produces identical counts
    rebuilt = load_raw_directory(raw_dir, db_path, rebuild=True)
    assert rebuilt.rebuilt is True
    assert rebuilt.files_loaded == 3
    assert rebuilt.files_skipped == 0
    assert rebuilt.reconciliation["station_status"]["table_row_count"] == 4
    assert rebuilt.reconciliation["station_information"]["table_row_count"] == 2

    with duckdb.connect(str(db_path)) as con:
        assert reconcile_raw_counts(con)["station_status"]["matched"] is True


def test_bad_file_rolls_back_and_does_not_update_manifest(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw_cache"
    db_path = tmp_path / "velib.duckdb"

    bad_station: dict[str, Any] = _status_station(1001)
    del bad_station["last_reported"]
    _write_gz_snapshot(
        raw_dir, "station_status", "2026-12-25", "20261225T201500Z", EPOCH_1, [bad_station]
    )

    with pytest.raises(SchemaDriftError, match="last_reported"):
        load_raw_directory(raw_dir, db_path)

    with duckdb.connect(str(db_path)) as con:
        assert con.execute("SELECT COUNT(*) FROM raw.station_status").fetchone()[0] == 0
        assert con.execute("SELECT COUNT(*) FROM raw.ingestion_manifest").fetchone()[0] == 0
