"""Offline unit and integration tests for weather and French holiday extractors."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from velib_pipeline.extract_context import (
    OPEN_METEO_ARCHIVE_URL,
    OPEN_METEO_FORECAST_URL,
    build_open_meteo_url,
    extract_and_load_holidays,
    extract_and_load_weather,
    parse_open_meteo_hourly,
    parse_public_holidays,
    parse_school_holidays,
)
from velib_pipeline.schemas import SchemaDriftError


def _open_meteo_bytes() -> bytes:
    return json.dumps(
        {
            "latitude": 48.8566,
            "longitude": 2.3522,
            "timezone": "UTC",
            "hourly": {
                "time": ["2026-12-25T00:00", "2026-12-25T01:00", "2026-12-25T02:00"],
                "temperature_2m": [5.1, 4.8, 4.5],
                "precipitation": [0.0, 0.2, 0.0],
                "rain": [0.0, 0.2, 0.0],
                "wind_speed_10m": [11.2, 10.5, 9.8],
                "weather_code": [3, 61, 3],
            },
        }
    ).encode("utf-8")


def _school_holidays_bytes() -> bytes:
    return json.dumps(
        {
            "total_count": 3,
            "results": [
                {
                    "description": "Vacances de Noël",
                    "population": "-",
                    "start_date": "2026-12-18T23:00:00+00:00",
                    "end_date": "2027-01-03T23:00:00+00:00",
                    "location": "Paris",
                    "zones": "Zone C",
                    "annee_scolaire": "2026-2027",
                },
                {
                    "description": "Vacances d'Été",
                    "population": "Élèves",
                    "start_date": "2027-07-02T22:00:00+00:00",
                    "end_date": "2027-09-01T22:00:00+00:00",
                    "location": "Paris",
                    "zones": "Zone C",
                    "annee_scolaire": "2026-2027",
                },
                {
                    "description": "Vacances d'Été",
                    "population": "Enseignants",
                    "start_date": "2027-07-02T22:00:00+00:00",
                    "end_date": "2027-08-31T22:00:00+00:00",
                    "location": "Paris",
                    "zones": "Zone C",
                    "annee_scolaire": "2026-2027",
                },
            ],
        }
    ).encode("utf-8")


def test_parse_open_meteo_happy_path_and_drift() -> None:
    rows = parse_open_meteo_hourly(_open_meteo_bytes(), OPEN_METEO_FORECAST_URL)
    assert len(rows) == 3
    assert rows[1]["precipitation_mm"] == 0.2
    assert rows[1]["weather_code"] == 61

    missing_temp = json.loads(_open_meteo_bytes())
    del missing_temp["hourly"]["temperature_2m"]
    with pytest.raises(SchemaDriftError, match="temperature_2m"):
        parse_open_meteo_hourly(json.dumps(missing_temp).encode(), OPEN_METEO_FORECAST_URL)

    mismatch_len = json.loads(_open_meteo_bytes())
    mismatch_len["hourly"]["rain"] = [0.0]
    with pytest.raises(SchemaDriftError, match="length mismatch"):
        parse_open_meteo_hourly(json.dumps(mismatch_len).encode(), OPEN_METEO_FORECAST_URL)


def test_build_open_meteo_url_switches_to_archive_for_old_dates() -> None:
    recent = build_open_meteo_url(
        date(2026, 12, 20), date(2026, 12, 26), today_utc=date(2026, 12, 26)
    )
    assert recent.startswith(OPEN_METEO_FORECAST_URL)

    old = build_open_meteo_url(
        date(2026, 9, 1), date(2026, 9, 2), today_utc=date(2026, 12, 26)
    )
    assert old.startswith(OPEN_METEO_ARCHIVE_URL)


def test_parse_public_holidays_happy_and_bad() -> None:
    raw = json.dumps({"2026-12-25": "Jour de Noël", "2026-01-01": "1er janvier"}).encode()
    rows = parse_public_holidays(raw)
    assert [r["holiday_date"] for r in rows] == [date(2026, 1, 1), date(2026, 12, 25)]

    with pytest.raises(SchemaDriftError, match="Malformed"):
        parse_public_holidays(b"{bad-json")


def test_parse_school_holidays_converts_paris_timezone_and_filters_teachers() -> None:
    rows = parse_school_holidays(_school_holidays_bytes())
    assert len(rows) == 2

    by_name = {r["holiday_name"]: r for r in rows}

    noel = by_name["Vacances de Noël"]
    assert noel["start_date_paris"] == date(2026, 12, 19)
    assert noel["end_date_paris_exclusive"] == date(2027, 1, 4)

    summer = by_name["Vacances d'Été"]
    assert summer["population"] == "Élèves"
    assert summer["start_date_paris"] == date(2027, 7, 3)
    assert summer["end_date_paris_exclusive"] == date(2027, 9, 2)


def test_parse_school_holidays_normalizes_single_day_bridge() -> None:
    raw = json.dumps(
        {
            "total_count": 1,
            "results": [
                {
                    "description": "Pont de l'Ascension",
                    "population": "-",
                    "start_date": "2027-05-06T22:00:00+00:00",
                    "end_date": "2027-05-06T22:00:00+00:00",
                    "location": "Paris",
                    "zones": "Zone C",
                    "annee_scolaire": "2026-2027",
                }
            ],
        }
    ).encode("utf-8")
    rows = parse_school_holidays(raw)
    assert len(rows) == 1
    assert rows[0]["start_date_paris"] == date(2027, 5, 7)
    assert rows[0]["end_date_paris_exclusive"] == date(2027, 5, 8)


def test_weather_and_holidays_loaders_are_idempotent(tmp_path: Path) -> None:
    db_path = tmp_path / "velib.duckdb"
    raw_dir = tmp_path / "raw"

    weather_res1 = extract_and_load_weather(
        db_path,
        date(2026, 12, 25),
        date(2026, 12, 25),
        raw_local_dir=raw_dir,
        fetcher=lambda _url: _open_meteo_bytes(),
    )
    weather_res2 = extract_and_load_weather(
        db_path,
        date(2026, 12, 25),
        date(2026, 12, 25),
        raw_local_dir=raw_dir,
        fetcher=lambda _url: _open_meteo_bytes(),
    )
    assert weather_res1["table_row_count"] == 3
    assert weather_res2["table_row_count"] == 3

    def _holiday_fetcher(url: str) -> bytes:
        if "jours-feries" in url:
            if "2026" in url:
                return json.dumps({"2026-12-25": "Jour de Noël"}).encode()
            return json.dumps({"2027-01-01": "1er janvier"}).encode()
        return _school_holidays_bytes()

    hol_res1 = extract_and_load_holidays(
        db_path, years=[2026, 2027], raw_local_dir=raw_dir, fetcher=_holiday_fetcher
    )
    hol_res2 = extract_and_load_holidays(
        db_path, years=[2026, 2027], raw_local_dir=raw_dir, fetcher=_holiday_fetcher
    )
    assert hol_res1["public_holidays_table_count"] == 2
    assert hol_res2["public_holidays_table_count"] == 2
    assert hol_res1["school_holidays_table_count"] == 2
    assert hol_res2["school_holidays_table_count"] == 2

    with duckdb.connect(str(db_path), read_only=True) as con:
        assert con.execute("SELECT COUNT(*) FROM raw.weather_hourly").fetchone()[0] == 3
        assert con.execute("SELECT COUNT(*) FROM raw.public_holidays").fetchone()[0] == 2
        assert con.execute("SELECT COUNT(*) FROM raw.school_holidays").fetchone()[0] == 2
