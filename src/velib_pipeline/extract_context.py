"""Extractors for Paris hourly weather (Open-Meteo) and French holiday calendars.

Data licenses (attributed in README and dashboard):
- Open-Meteo free non-commercial API (< 10,000 req/day): CC-BY 4.0
- French public holidays (calendrier.api.gouv.fr): Licence Ouverte
- Paris (Zone C) school holidays (data.education.gouv.fr): Licence Ouverte
"""

from __future__ import annotations

import argparse
import gzip
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb

from velib_pipeline.config import Settings
from velib_pipeline.schemas import SchemaDriftError

PARIS_LAT = 48.8566
PARIS_LON = 2.3522
PARIS_TZ = ZoneInfo("Europe/Paris")
USER_AGENT = "velib-reliability-context/0.1"

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
PUBLIC_HOLIDAYS_URL_TEMPLATE = "https://calendrier.api.gouv.fr/jours-feries/metropole/{year}.json"
SCHOOL_HOLIDAYS_URL = (
    "https://data.education.gouv.fr/api/explore/v2.1/catalog/datasets/"
    "fr-en-calendrier-scolaire/records"
)

WEATHER_HOURLY_VARS = (
    "temperature_2m",
    "precipitation",
    "rain",
    "wind_speed_10m",
    "weather_code",
)


def fetch_bytes(
    url: str,
    timeout: int = 20,
    retries: int = 2,
    backoff_seconds: float = 2.0,
) -> bytes:
    """Fetch raw bytes from ``url`` with bounded retries on transient errors."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    attempt = 0
    while True:
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            if 500 <= exc.code < 600 and attempt < retries:
                attempt += 1
                time.sleep(backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise RuntimeError(f"HTTP {exc.code} fetching {url}: {exc.reason}") from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            if attempt < retries:
                attempt += 1
                time.sleep(backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise RuntimeError(f"Network error fetching {url}: {exc}") from exc


def _optional_float(value: Any, field: str, context: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaDriftError(f"{context}: '{field}' must be numeric or null, got {value!r}")
    return float(value)


def _optional_int(value: Any, field: str, context: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise SchemaDriftError(f"{context}: '{field}' must be int or null, got {value!r}")
    return value


def _archive_context_bytes(raw_local_dir: Path | None, rel_path: str, raw_bytes: bytes) -> None:
    if raw_local_dir is None:
        return
    dest = raw_local_dir / "context" / rel_path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(gzip.compress(raw_bytes))


def init_context_schema(con: duckdb.DuckDBPyConnection) -> None:
    """Create raw context tables (weather, public holidays, school holidays) if missing."""
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.weather_hourly (
            observed_hour_utc TIMESTAMPTZ PRIMARY KEY,
            temperature_c DOUBLE,
            precipitation_mm DOUBLE,
            rain_mm DOUBLE,
            wind_speed_kmh DOUBLE,
            weather_code INTEGER,
            source_url VARCHAR NOT NULL,
            loaded_at_utc TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.public_holidays (
            holiday_date DATE PRIMARY KEY,
            holiday_name VARCHAR NOT NULL,
            zone VARCHAR NOT NULL,
            loaded_at_utc TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.school_holidays (
            school_year VARCHAR NOT NULL,
            holiday_name VARCHAR NOT NULL,
            start_date_paris DATE NOT NULL,
            end_date_paris_exclusive DATE NOT NULL,
            population VARCHAR NOT NULL,
            zone VARCHAR NOT NULL,
            location VARCHAR NOT NULL,
            loaded_at_utc TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (school_year, holiday_name, start_date_paris)
        )
        """
    )


def parse_open_meteo_hourly(raw_bytes: bytes, source_url: str) -> list[dict[str, Any]]:
    """Strictly validate and parse an Open-Meteo hourly JSON response."""
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaDriftError(f"Malformed Open-Meteo JSON: {exc}") from exc

    if not isinstance(payload, dict):
        raise SchemaDriftError("Open-Meteo response root must be a JSON object")

    hourly = payload.get("hourly")
    if not isinstance(hourly, dict):
        raise SchemaDriftError("Open-Meteo response missing 'hourly' object")

    required = ("time", *WEATHER_HOURLY_VARS)
    missing = [key for key in required if key not in hourly]
    if missing:
        raise SchemaDriftError(f"Open-Meteo 'hourly' missing required fields: {missing}")

    lengths = {}
    for key in required:
        series = hourly[key]
        if not isinstance(series, list) or not series:
            raise SchemaDriftError(f"Open-Meteo 'hourly.{key}' must be a non-empty list")
        lengths[key] = len(series)

    if len(set(lengths.values())) != 1:
        raise SchemaDriftError(f"Open-Meteo 'hourly' array length mismatch: {lengths}")

    rows: list[dict[str, Any]] = []
    seen_hours: set[datetime] = set()
    for idx in range(lengths["time"]):
        ctx = f"Open-Meteo hourly[{idx}]"
        raw_ts = hourly["time"][idx]
        if not isinstance(raw_ts, str):
            raise SchemaDriftError(f"{ctx}: 'time' must be ISO string, got {raw_ts!r}")
        try:
            dt = datetime.fromisoformat(raw_ts)
        except ValueError as exc:
            raise SchemaDriftError(f"{ctx}: invalid ISO timestamp {raw_ts!r}") from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        else:
            dt = dt.astimezone(UTC)

        if dt in seen_hours:
            raise SchemaDriftError(f"{ctx}: duplicate observed_hour_utc {dt.isoformat()}")
        seen_hours.add(dt)

        rows.append(
            {
                "observed_hour_utc": dt,
                "temperature_c": _optional_float(
                    hourly["temperature_2m"][idx], "temperature_2m", ctx
                ),
                "precipitation_mm": _optional_float(
                    hourly["precipitation"][idx], "precipitation", ctx
                ),
                "rain_mm": _optional_float(hourly["rain"][idx], "rain", ctx),
                "wind_speed_kmh": _optional_float(
                    hourly["wind_speed_10m"][idx], "wind_speed_10m", ctx
                ),
                "weather_code": _optional_int(hourly["weather_code"][idx], "weather_code", ctx),
                "source_url": source_url,
            }
        )

    return rows


def parse_public_holidays(raw_bytes: bytes, zone: str = "metropole") -> list[dict[str, Any]]:
    """Strictly validate and parse ``calendrier.api.gouv.fr`` JSON mapping."""
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaDriftError(f"Malformed public holidays JSON: {exc}") from exc

    if not isinstance(payload, dict) or not payload:
        raise SchemaDriftError("Public holidays payload must be a non-empty JSON object")

    rows: list[dict[str, Any]] = []
    for raw_date, raw_name in sorted(payload.items()):
        try:
            holiday_date = date.fromisoformat(raw_date)
        except (TypeError, ValueError) as exc:
            raise SchemaDriftError(f"Invalid public holiday date key: {raw_date!r}") from exc
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise SchemaDriftError(
                f"Public holiday name for {raw_date} must be non-empty str, got {raw_name!r}"
            )
        rows.append(
            {
                "holiday_date": holiday_date,
                "holiday_name": raw_name.strip(),
                "zone": zone,
            }
        )

    return rows


def parse_school_holidays(raw_bytes: bytes) -> list[dict[str, Any]]:
    """Strictly parse Paris Zone C school holidays, converting UTC instants to Paris dates.

    The official API encodes Paris local midnight as UTC (``22:00Z`` in CEST,
    ``23:00Z`` in CET). Converting to ``Europe/Paris`` before extracting ``.date()``
    prevents a 1-day boundary shift. Excludes teacher-only rows (``Enseignants``).
    """
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaDriftError(f"Malformed school holidays JSON: {exc}") from exc

    if not isinstance(payload, dict):
        raise SchemaDriftError("School holidays payload must be a JSON object")

    results = payload.get("results")
    if not isinstance(results, list) or not results:
        raise SchemaDriftError("School holidays 'results' must be a non-empty list")

    required = (
        "description",
        "population",
        "start_date",
        "end_date",
        "location",
        "zones",
        "annee_scolaire",
    )

    deduped: dict[tuple[str, str, date], dict[str, Any]] = {}
    for idx, entry in enumerate(results):
        ctx = f"school_holidays[{idx}]"
        if not isinstance(entry, dict):
            raise SchemaDriftError(f"{ctx}: entry must be a JSON object")
        missing = [key for key in required if key not in entry]
        if missing:
            raise SchemaDriftError(f"{ctx}: missing required keys {missing}")

        population = entry["population"]
        if not isinstance(population, str):
            raise SchemaDriftError(f"{ctx}: 'population' must be str, got {population!r}")
        if population == "Enseignants":
            continue

        try:
            start_dt = datetime.fromisoformat(entry["start_date"]).astimezone(PARIS_TZ)
            end_dt = datetime.fromisoformat(entry["end_date"]).astimezone(PARIS_TZ)
        except (TypeError, ValueError) as exc:
            raise SchemaDriftError(f"{ctx}: invalid start_date/end_date timestamp") from exc

        start_paris = start_dt.date()
        end_paris_excl = end_dt.date()
        if end_paris_excl < start_paris:
            raise SchemaDriftError(
                f"{ctx}: end_date ({end_paris_excl}) must not be before start_date ({start_paris})"
            )
        # data.education.gouv.fr encodes single-day bridge days (e.g. Pont de l'Ascension)
        # with start_date == end_date; normalize to a 1-day half-open interval.
        if end_paris_excl == start_paris:
            end_paris_excl = start_paris + timedelta(days=1)

        school_year = entry["annee_scolaire"]
        holiday_name = entry["description"]
        zone = entry["zones"]
        location = entry["location"]
        for field_name, val in (
            ("annee_scolaire", school_year),
            ("description", holiday_name),
            ("zones", zone),
            ("location", location),
        ):
            if not isinstance(val, str) or not val.strip():
                raise SchemaDriftError(f"{ctx}: '{field_name}' must be non-empty str, got {val!r}")

        pk = (school_year.strip(), holiday_name.strip(), start_paris)
        deduped[pk] = {
            "school_year": pk[0],
            "holiday_name": pk[1],
            "start_date_paris": pk[2],
            "end_date_paris_exclusive": end_paris_excl,
            "population": population.strip(),
            "zone": zone.strip(),
            "location": location.strip(),
        }

    return [deduped[key] for key in sorted(deduped)]


def build_open_meteo_url(date_from: date, date_to: date, *, today_utc: date | None = None) -> str:
    """Build Open-Meteo URL, choosing archive vs. forecast endpoint by date age."""
    ref_today = today_utc if today_utc is not None else datetime.now(tz=UTC).date()
    base = OPEN_METEO_ARCHIVE_URL if (ref_today - date_from).days > 60 else OPEN_METEO_FORECAST_URL
    params = urllib.parse.urlencode(
        {
            "latitude": PARIS_LAT,
            "longitude": PARIS_LON,
            "hourly": ",".join(WEATHER_HOURLY_VARS),
            "timezone": "UTC",
            "start_date": date_from.isoformat(),
            "end_date": date_to.isoformat(),
        }
    )
    return f"{base}?{params}"


def build_school_holidays_url(school_years: list[str]) -> str:
    """Build OpenDataSoft v2.1 URL for Paris (Zone C) school holidays."""
    quoted_years = ",".join(f'"{yr}"' for yr in sorted(set(school_years)))
    where = (
        f'zones="Zone C" and location="Paris" and annee_scolaire in ({quoted_years})'
    )
    params = urllib.parse.urlencode({"where": where, "limit": 100})
    return f"{SCHOOL_HOLIDAYS_URL}?{params}"


def _derive_school_years(years: list[int]) -> list[str]:
    school_years: set[str] = set()
    for yr in years:
        school_years.add(f"{yr - 1}-{yr}")
        school_years.add(f"{yr}-{yr + 1}")
    return sorted(school_years)


def extract_and_load_weather(
    db_path: Path,
    date_from: date,
    date_to: date,
    *,
    raw_local_dir: Path | None = None,
    fetcher: Callable[[str], bytes] = fetch_bytes,
    today_utc: date | None = None,
) -> dict[str, Any]:
    """Fetch Open-Meteo hourly weather for ``[date_from, date_to]`` and upsert idempotently."""
    if date_to < date_from:
        raise ValueError(f"date_to ({date_to}) must be >= date_from ({date_from})")

    url = build_open_meteo_url(date_from, date_to, today_utc=today_utc)
    raw_bytes = fetcher(url)
    rows = parse_open_meteo_hourly(raw_bytes, url)
    _archive_context_bytes(
        raw_local_dir,
        f"weather/open_meteo_{date_from.isoformat()}_{date_to.isoformat()}.json.gz",
        raw_bytes,
    )

    loaded_at = datetime.now(tz=UTC)
    range_start = datetime(date_from.year, date_from.month, date_from.day, 0, 0, 0, tzinfo=UTC)
    range_end = datetime(date_to.year, date_to.month, date_to.day, 23, 59, 59, tzinfo=UTC)

    db_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path)) as con:
        init_context_schema(con)
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(
                """
                DELETE FROM raw.weather_hourly
                WHERE observed_hour_utc >= ? AND observed_hour_utc <= ?
                """,
                [range_start, range_end],
            )
            con.execute(
                """
                INSERT INTO raw.weather_hourly (
                    observed_hour_utc,
                    temperature_c,
                    precipitation_mm,
                    rain_mm,
                    wind_speed_kmh,
                    weather_code,
                    source_url,
                    loaded_at_utc
                )
                SELECT
                    UNNEST(?::TIMESTAMPTZ[]),
                    UNNEST(?::DOUBLE[]),
                    UNNEST(?::DOUBLE[]),
                    UNNEST(?::DOUBLE[]),
                    UNNEST(?::DOUBLE[]),
                    UNNEST(?::INTEGER[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::TIMESTAMPTZ[])
                """,
                [
                    [r["observed_hour_utc"] for r in rows],
                    [r["temperature_c"] for r in rows],
                    [r["precipitation_mm"] for r in rows],
                    [r["rain_mm"] for r in rows],
                    [r["wind_speed_kmh"] for r in rows],
                    [r["weather_code"] for r in rows],
                    [r["source_url"] for r in rows],
                    [loaded_at for _ in rows],
                ],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        total_rows = int(con.execute("SELECT COUNT(*) FROM raw.weather_hourly").fetchone()[0])

    return {
        "date_from": date_from.isoformat(),
        "date_to": date_to.isoformat(),
        "rows_loaded": len(rows),
        "table_row_count": total_rows,
        "endpoint": url.split("?", 1)[0],
    }


def extract_and_load_holidays(
    db_path: Path,
    years: list[int] | None = None,
    *,
    raw_local_dir: Path | None = None,
    fetcher: Callable[[str], bytes] = fetch_bytes,
) -> dict[str, Any]:
    """Fetch French public holidays and Paris Zone C school holidays idempotently."""
    target_years = sorted(set(years)) if years else [2026, 2027]
    school_years = _derive_school_years(target_years)

    public_rows: list[dict[str, Any]] = []
    for yr in target_years:
        url = PUBLIC_HOLIDAYS_URL_TEMPLATE.format(year=yr)
        raw_bytes = fetcher(url)
        _archive_context_bytes(raw_local_dir, f"holidays/public_holidays_{yr}.json.gz", raw_bytes)
        public_rows.extend(parse_public_holidays(raw_bytes))

    school_url = build_school_holidays_url(school_years)
    school_raw = fetcher(school_url)
    _archive_context_bytes(
        raw_local_dir,
        f"holidays/school_holidays_{school_years[0]}_{school_years[-1]}.json.gz",
        school_raw,
    )
    school_rows = parse_school_holidays(school_raw)

    loaded_at = datetime.now(tz=UTC)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path)) as con:
        init_context_schema(con)
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(
                """
                DELETE FROM raw.public_holidays
                WHERE EXTRACT(YEAR FROM holiday_date)::INTEGER = ANY(?::INTEGER[])
                """,
                [target_years],
            )
            con.execute(
                """
                INSERT INTO raw.public_holidays (holiday_date, holiday_name, zone, loaded_at_utc)
                SELECT
                    UNNEST(?::DATE[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::TIMESTAMPTZ[])
                """,
                [
                    [r["holiday_date"] for r in public_rows],
                    [r["holiday_name"] for r in public_rows],
                    [r["zone"] for r in public_rows],
                    [loaded_at for _ in public_rows],
                ],
            )

            con.execute(
                """
                DELETE FROM raw.school_holidays
                WHERE school_year = ANY(?::VARCHAR[])
                """,
                [school_years],
            )
            con.execute(
                """
                INSERT INTO raw.school_holidays (
                    school_year,
                    holiday_name,
                    start_date_paris,
                    end_date_paris_exclusive,
                    population,
                    zone,
                    location,
                    loaded_at_utc
                )
                SELECT
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::DATE[]),
                    UNNEST(?::DATE[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::VARCHAR[]),
                    UNNEST(?::TIMESTAMPTZ[])
                """,
                [
                    [r["school_year"] for r in school_rows],
                    [r["holiday_name"] for r in school_rows],
                    [r["start_date_paris"] for r in school_rows],
                    [r["end_date_paris_exclusive"] for r in school_rows],
                    [r["population"] for r in school_rows],
                    [r["zone"] for r in school_rows],
                    [r["location"] for r in school_rows],
                    [loaded_at for _ in school_rows],
                ],
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

        public_total = int(con.execute("SELECT COUNT(*) FROM raw.public_holidays").fetchone()[0])
        school_total = int(con.execute("SELECT COUNT(*) FROM raw.school_holidays").fetchone()[0])

    return {
        "years": target_years,
        "school_years": school_years,
        "public_holidays_loaded": len(public_rows),
        "public_holidays_table_count": public_total,
        "school_holidays_loaded": len(school_rows),
        "school_holidays_table_count": school_total,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = Settings.from_env()
    today_utc = datetime.now(tz=UTC).date()
    parser = argparse.ArgumentParser(
        description="Fetch Paris weather (Open-Meteo) and French holidays into DuckDB."
    )
    parser.add_argument(
        "--date-from", type=date.fromisoformat, default=today_utc - timedelta(days=1)
    )
    parser.add_argument("--date-to", type=date.fromisoformat, default=today_utc)
    parser.add_argument("--years", type=int, nargs="+", default=[2026, 2027])
    parser.add_argument("--db-path", type=Path, default=settings.duckdb_path)
    parser.add_argument("--raw-dir", type=Path, default=settings.raw_local_dir)
    parser.add_argument("--skip-weather", action="store_true")
    parser.add_argument("--skip-holidays", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``velib-extract-context``."""
    args = _parse_args(argv)
    output: dict[str, Any] = {}

    if not args.skip_weather:
        output["weather"] = extract_and_load_weather(
            db_path=args.db_path,
            date_from=args.date_from,
            date_to=args.date_to,
            raw_local_dir=args.raw_dir,
        )

    if not args.skip_holidays:
        output["holidays"] = extract_and_load_holidays(
            db_path=args.db_path,
            years=args.years,
            raw_local_dir=args.raw_dir,
        )

    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
