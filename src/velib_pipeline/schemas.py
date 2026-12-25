"""Strict GBFS raw payload validation and parsing (fail loudly on drift)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

_PARTITION_DATE_RE = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")

REQUIRED_STATUS_KEYS = frozenset(
    {
        "station_id",
        "stationCode",
        "num_bikes_available",
        "numBikesAvailable",
        "num_docks_available",
        "numDocksAvailable",
        "num_bikes_available_types",
        "is_installed",
        "is_renting",
        "is_returning",
        "last_reported",
    }
)

REQUIRED_INFO_KEYS = frozenset(
    {
        "station_id",
        "stationCode",
        "name",
        "lat",
        "lon",
        "capacity",
    }
)


class SchemaDriftError(ValueError):
    """Raised when a raw GBFS payload violates expected schema or invariants."""


@dataclass(frozen=True)
class ParsedFeed:
    """Validated rows parsed from a single raw GBFS JSON snapshot."""

    feed_name: str
    source_key: str
    feed_last_updated_utc: datetime
    partition_date: date
    rows: list[dict[str, Any]]


def _require_int(value: Any, field: str, context: str, *, allow_zero: bool = True) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise SchemaDriftError(f"{context}: field '{field}' must be int, got {value!r}")
    if value < 0 or (not allow_zero and value == 0):
        op = ">=" if allow_zero else ">"
        raise SchemaDriftError(f"{context}: field '{field}' must be {op} 0, got {value!r}")
    return value


def _require_float(value: Any, field: str, context: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaDriftError(f"{context}: field '{field}' must be float, got {value!r}")
    return float(value)


def _require_str(value: Any, field: str, context: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise SchemaDriftError(f"{context}: field '{field}' must be str, got {value!r}")
    if not allow_empty and not value:
        raise SchemaDriftError(f"{context}: field '{field}' must not be empty")
    return value


def _require_flag_01(value: Any, field: str, context: str) -> int:
    parsed = _require_int(value, field, context)
    if parsed not in (0, 1):
        raise SchemaDriftError(f"{context}: field '{field}' must be 0 or 1, got {parsed!r}")
    return parsed


def _optional_str(value: Any, field: str, context: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise SchemaDriftError(f"{context}: field '{field}' must be str or null, got {value!r}")
    return value


def extract_partition_date_from_key(s3_key: str, fallback_utc: datetime | None = None) -> date:
    """Extract ``dt=YYYY-MM-DD`` from an S3 key, or fall back to ``fallback_utc``."""
    match = _PARTITION_DATE_RE.search(s3_key)
    if match:
        return date.fromisoformat(match.group(1))
    if fallback_utc is not None:
        return fallback_utc.astimezone(UTC).date()
    raise SchemaDriftError(f"Cannot extract partition date 'dt=YYYY-MM-DD' from key: {s3_key!r}")


def _load_envelope(
    feed_name: str, raw_bytes: bytes, source_key: str
) -> tuple[datetime, date, list[dict[str, Any]]]:
    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaDriftError(f"{source_key}: malformed JSON in {feed_name}: {exc}") from exc

    if not isinstance(payload, dict):
        raise SchemaDriftError(f"{source_key}: {feed_name} root must be a JSON object")

    last_updated = _require_int(
        payload.get("lastUpdatedOther"), "lastUpdatedOther", source_key, allow_zero=False
    )
    feed_ts = datetime.fromtimestamp(last_updated, tz=UTC)
    part_date = extract_partition_date_from_key(source_key, fallback_utc=feed_ts)

    data = payload.get("data")
    if not isinstance(data, dict):
        raise SchemaDriftError(f"{source_key}: missing or invalid 'data' object")

    stations = data.get("stations")
    if not isinstance(stations, list) or not stations:
        raise SchemaDriftError(f"{source_key}: 'data.stations' must be a non-empty list")

    return feed_ts, part_date, stations


def _extract_bike_types(raw_types: Any, context: str) -> tuple[int, int]:
    if not isinstance(raw_types, list):
        raise SchemaDriftError(
            f"{context}: 'num_bikes_available_types' must be a list, got {type(raw_types).__name__}"
        )
    merged: dict[str, int] = {}
    for entry in raw_types:
        if not isinstance(entry, dict):
            raise SchemaDriftError(
                f"{context}: entry in 'num_bikes_available_types' must be dict, got {entry!r}"
            )
        for key, val in entry.items():
            if key in merged:
                raise SchemaDriftError(
                    f"{context}: duplicate bike type key {key!r} in 'num_bikes_available_types'"
                )
            merged[key] = _require_int(val, f"num_bikes_available_types.{key}", context)

    for required in ("mechanical", "ebike"):
        if required not in merged:
            raise SchemaDriftError(
                f"{context}: missing required bike type key {required!r} "
                f"in 'num_bikes_available_types' (got {sorted(merged)})"
            )

    return merged["mechanical"], merged["ebike"]


def parse_station_status(raw_bytes: bytes, source_key: str) -> ParsedFeed:
    """Validate and parse a raw ``station_status`` JSON payload."""
    feed_ts, part_date, stations = _load_envelope("station_status", raw_bytes, source_key)
    seen_ids: set[int] = set()
    rows: list[dict[str, Any]] = []

    for idx, station in enumerate(stations):
        ctx = f"{source_key} station_status[{idx}]"
        if not isinstance(station, dict):
            raise SchemaDriftError(f"{ctx}: station entry must be a JSON object")
        missing = REQUIRED_STATUS_KEYS - station.keys()
        if missing:
            raise SchemaDriftError(f"{ctx}: missing required keys {sorted(missing)}")

        station_id = _require_int(station["station_id"], "station_id", ctx, allow_zero=False)
        if station_id in seen_ids:
            raise SchemaDriftError(f"{ctx}: duplicate station_id {station_id}")
        seen_ids.add(station_id)

        num_bikes = _require_int(station["num_bikes_available"], "num_bikes_available", ctx)
        num_bikes_camel = _require_int(station["numBikesAvailable"], "numBikesAvailable", ctx)
        if num_bikes != num_bikes_camel:
            raise SchemaDriftError(
                f"{ctx}: num_bikes_available ({num_bikes}) != numBikesAvailable ({num_bikes_camel})"
            )

        num_docks = _require_int(station["num_docks_available"], "num_docks_available", ctx)
        num_docks_camel = _require_int(station["numDocksAvailable"], "numDocksAvailable", ctx)
        if num_docks != num_docks_camel:
            raise SchemaDriftError(
                f"{ctx}: num_docks_available ({num_docks}) != numDocksAvailable ({num_docks_camel})"
            )

        mechanical, ebike = _extract_bike_types(station["num_bikes_available_types"], ctx)
        if mechanical + ebike != num_bikes:
            raise SchemaDriftError(
                f"{ctx}: mechanical ({mechanical}) + ebike ({ebike}) "
                f"!= num_bikes_available ({num_bikes})"
            )

        last_reported_epoch = _require_int(
            station["last_reported"], "last_reported", ctx, allow_zero=False
        )

        rows.append(
            {
                "feed_last_updated_utc": feed_ts,
                "station_id": station_id,
                "station_code": _require_str(station["stationCode"], "stationCode", ctx),
                "num_bikes_available": num_bikes,
                "num_mechanical_available": mechanical,
                "num_ebike_available": ebike,
                "num_docks_available": num_docks,
                "is_installed": _require_flag_01(station["is_installed"], "is_installed", ctx),
                "is_renting": _require_flag_01(station["is_renting"], "is_renting", ctx),
                "is_returning": _require_flag_01(station["is_returning"], "is_returning", ctx),
                "last_reported_utc": datetime.fromtimestamp(last_reported_epoch, tz=UTC),
                "station_opening_hours": _optional_str(
                    station.get("station_opening_hours"), "station_opening_hours", ctx
                ),
                "source_key": source_key,
            }
        )

    return ParsedFeed(
        feed_name="station_status",
        source_key=source_key,
        feed_last_updated_utc=feed_ts,
        partition_date=part_date,
        rows=rows,
    )


def parse_station_information(raw_bytes: bytes, source_key: str) -> ParsedFeed:
    """Validate and parse a raw ``station_information`` JSON payload."""
    feed_ts, part_date, stations = _load_envelope("station_information", raw_bytes, source_key)
    seen_ids: set[int] = set()
    rows: list[dict[str, Any]] = []

    for idx, station in enumerate(stations):
        ctx = f"{source_key} station_information[{idx}]"
        if not isinstance(station, dict):
            raise SchemaDriftError(f"{ctx}: station entry must be a JSON object")
        missing = REQUIRED_INFO_KEYS - station.keys()
        if missing:
            raise SchemaDriftError(f"{ctx}: missing required keys {sorted(missing)}")

        station_id = _require_int(station["station_id"], "station_id", ctx, allow_zero=False)
        if station_id in seen_ids:
            raise SchemaDriftError(f"{ctx}: duplicate station_id {station_id}")
        seen_ids.add(station_id)

        rental_methods = station.get("rental_methods")
        if rental_methods is None:
            has_credit_card = False
        elif isinstance(rental_methods, list) and all(
            isinstance(item, str) for item in rental_methods
        ):
            has_credit_card = "CREDITCARD" in rental_methods
        else:
            raise SchemaDriftError(
                f"{ctx}: 'rental_methods' must be a list of strings or null, got {rental_methods!r}"
            )

        rows.append(
            {
                "feed_last_updated_utc": feed_ts,
                "station_id": station_id,
                "station_code": _require_str(station["stationCode"], "stationCode", ctx),
                "name": _require_str(station["name"], "name", ctx),
                "lat": _require_float(station["lat"], "lat", ctx),
                "lon": _require_float(station["lon"], "lon", ctx),
                "capacity": _require_int(station["capacity"], "capacity", ctx),
                "has_credit_card_terminal": has_credit_card,
                "station_opening_hours": _optional_str(
                    station.get("station_opening_hours"), "station_opening_hours", ctx
                ),
                "source_key": source_key,
            }
        )

    return ParsedFeed(
        feed_name="station_information",
        source_key=source_key,
        feed_last_updated_utc=feed_ts,
        partition_date=part_date,
        rows=rows,
    )
