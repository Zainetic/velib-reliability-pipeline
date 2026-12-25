"""AWS Lambda collector for Vélib’ Métropole GBFS feeds.

Uses only the Python 3.13 standard library plus the runtime-provided ``boto3``
package to keep cold starts (INIT duration, billed on Lambda) minimal.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

DEFAULT_GBFS_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json"
)
DEFAULT_MAX_FEED_AGE_SECONDS = 900
USER_AGENT = "velib-reliability-collector/0.1"

ALLOWED_FEEDS = frozenset({"station_status", "station_information"})

REQUIRED_STATUS_KEYS = frozenset(
    {
        "station_id",
        "num_bikes_available",
        "num_docks_available",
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
        "name",
        "lat",
        "lon",
        "capacity",
    }
)

REQUIRED_KEYS_BY_FEED: dict[str, frozenset[str]] = {
    "station_status": REQUIRED_STATUS_KEYS,
    "station_information": REQUIRED_INFO_KEYS,
}


class CollectorError(RuntimeError):
    """Base error for collector failures."""


class SchemaValidationError(CollectorError):
    """Raised when an upstream GBFS payload violates expected structure."""


class StaleFeedError(CollectorError):
    """Raised when a feed's ``lastUpdatedOther`` exceeds the allowed age."""


def _is_positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def fetch_bytes(
    url: str,
    timeout: int = 15,
    retries: int = 2,
    backoff_seconds: float = 2.0,
) -> bytes:
    """Fetch raw bytes from ``url`` with bounded retries on transient failures."""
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
            raise CollectorError(f"HTTP {exc.code} fetching {url}: {exc.reason}") from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            if attempt < retries:
                attempt += 1
                time.sleep(backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise CollectorError(f"Network error fetching {url}: {exc}") from exc


def discover_feed_urls(gbfs_raw: bytes) -> dict[str, str]:
    """Parse ``gbfs.json`` and return a mapping of feed name to URL."""
    try:
        payload = json.loads(gbfs_raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaValidationError(f"Malformed gbfs.json payload: {exc}") from exc

    if not isinstance(payload, dict):
        raise SchemaValidationError("gbfs.json top-level value must be a JSON object")

    try:
        feeds_list = payload["data"]["en"]["feeds"]
    except (KeyError, TypeError) as exc:
        raise SchemaValidationError(
            "gbfs.json missing required path 'data.en.feeds'"
        ) from exc

    if not isinstance(feeds_list, list) or not feeds_list:
        raise SchemaValidationError("gbfs.json 'data.en.feeds' must be a non-empty list")

    feed_urls: dict[str, str] = {}
    for entry in feeds_list:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or not isinstance(entry.get("url"), str)
            or not entry["url"].startswith("https://")
        ):
            raise SchemaValidationError(f"Invalid feed entry in gbfs.json: {entry!r}")
        feed_urls[entry["name"]] = entry["url"]

    missing = ALLOWED_FEEDS - feed_urls.keys()
    if missing:
        raise SchemaValidationError(
            f"gbfs.json missing required feeds: {sorted(missing)}"
        )

    return feed_urls


def validate_feed_payload(feed_name: str, raw_bytes: bytes) -> tuple[int, int]:
    """Validate raw GBFS feed bytes and return ``(lastUpdatedOther, station_count)``."""
    if feed_name not in ALLOWED_FEEDS:
        raise SchemaValidationError(f"Unsupported feed name: {feed_name!r}")

    try:
        payload = json.loads(raw_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaValidationError(f"Malformed JSON in {feed_name}: {exc}") from exc

    if not isinstance(payload, dict):
        raise SchemaValidationError(f"{feed_name} top-level value must be a JSON object")

    last_updated = payload.get("lastUpdatedOther")
    if not _is_positive_int(last_updated):
        raise SchemaValidationError(
            f"{feed_name} missing or invalid 'lastUpdatedOther': {last_updated!r}"
        )

    data = payload.get("data")
    if not isinstance(data, dict):
        raise SchemaValidationError(f"{feed_name} missing or invalid 'data' object")

    stations = data.get("stations")
    if not isinstance(stations, list) or not stations:
        raise SchemaValidationError(
            f"{feed_name} 'data.stations' must be a non-empty list"
        )

    required_keys = REQUIRED_KEYS_BY_FEED[feed_name]
    for idx, station in enumerate(stations):
        if not isinstance(station, dict):
            raise SchemaValidationError(
                f"{feed_name} station at index {idx} is not a JSON object"
            )
        missing_keys = required_keys - station.keys()
        if missing_keys:
            raise SchemaValidationError(
                f"{feed_name} station at index {idx} missing required keys: "
                f"{sorted(missing_keys)}"
            )
        if feed_name == "station_status" and not isinstance(
            station["num_bikes_available_types"], list
        ):
            raise SchemaValidationError(
                f"{feed_name} station at index {idx} has non-list "
                "'num_bikes_available_types'"
            )

    return last_updated, len(stations)


def build_s3_key(feed_name: str, last_updated_epoch: int) -> str:
    """Build Hive-partitioned, idempotent S3 key for a feed snapshot."""
    ts = datetime.fromtimestamp(last_updated_epoch, tz=UTC)
    dt_part = ts.strftime("%Y-%m-%d")
    stamp = ts.strftime("%Y%m%dT%H%M%SZ")
    return f"raw/{feed_name}/dt={dt_part}/{feed_name}_{stamp}.json.gz"


def collect_feeds(
    feeds: list[str],
    bucket: str,
    gbfs_url: str = DEFAULT_GBFS_URL,
    max_feed_age_seconds: int = DEFAULT_MAX_FEED_AGE_SECONDS,
    *,
    fetcher: Callable[[str], bytes] = fetch_bytes,
    s3_client: Any | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(tz=UTC),
) -> dict[str, Any]:
    """Fetch, validate, compress, and archive requested GBFS feeds to S3.

    If a feed's ``lastUpdatedOther`` is older than ``max_feed_age_seconds``,
    the raw snapshot is still archived for forensic evidence before raising
    :class:`StaleFeedError`.
    """
    if not isinstance(feeds, list) or not feeds:
        raise SchemaValidationError("'feeds' must be a non-empty list")

    unknown = sorted({str(f) for f in feeds if f not in ALLOWED_FEEDS})
    if unknown:
        raise SchemaValidationError(f"Unsupported feed(s) requested: {unknown}")

    if not bucket:
        raise CollectorError("S3 bucket name must not be empty")

    client = s3_client if s3_client is not None else boto3.client("s3")
    feed_urls = discover_feed_urls(fetcher(gbfs_url))

    archived: list[dict[str, Any]] = []
    stale_feeds: list[dict[str, Any]] = []

    for feed_name in feeds:
        feed_url = feed_urls[feed_name]
        fetched_at = now_fn()
        if fetched_at.tzinfo is None:
            fetched_at = fetched_at.replace(tzinfo=UTC)

        raw_bytes = fetcher(feed_url)
        last_updated_epoch, station_count = validate_feed_payload(feed_name, raw_bytes)
        feed_age_seconds = int(fetched_at.timestamp()) - last_updated_epoch
        gz_bytes = gzip.compress(raw_bytes)
        s3_key = build_s3_key(feed_name, last_updated_epoch)

        metadata = {
            "fetched_at_utc": fetched_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "feed_last_updated": str(last_updated_epoch),
            "feed_age_seconds": str(feed_age_seconds),
            "station_count": str(station_count),
            "raw_bytes": str(len(raw_bytes)),
            "gzip_bytes": str(len(gz_bytes)),
            "source_url": feed_url,
        }

        client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=gz_bytes,
            ContentType="application/json",
            ContentEncoding="gzip",
            Metadata=metadata,
        )

        record = {
            "feed": feed_name,
            "s3_key": s3_key,
            "station_count": station_count,
            "feed_last_updated": last_updated_epoch,
            "feed_age_seconds": feed_age_seconds,
            "raw_bytes": len(raw_bytes),
            "gzip_bytes": len(gz_bytes),
            "fetched_at_utc": metadata["fetched_at_utc"],
        }
        archived.append(record)
        logger.info(json.dumps({"event": "feed_archived", **record}))

        if feed_age_seconds > max_feed_age_seconds:
            stale_feeds.append(record)

    if stale_feeds:
        details = ", ".join(
            f"{item['feed']} age={item['feed_age_seconds']}s" for item in stale_feeds
        )
        raise StaleFeedError(
            f"Upstream GBFS feed exceeded max age ({max_feed_age_seconds}s): {details}"
        )

    return {"bucket": bucket, "archived": archived}


def lambda_handler(event: dict[str, Any] | None, context: object | None) -> dict[str, Any]:
    """AWS Lambda entry point."""
    bucket = os.environ["S3_BUCKET"]
    gbfs_url = os.environ.get("GBFS_URL", DEFAULT_GBFS_URL)
    max_feed_age_seconds = int(
        os.environ.get("MAX_FEED_AGE_SECONDS", str(DEFAULT_MAX_FEED_AGE_SECONDS))
    )
    feeds = (event or {}).get("feeds", ["station_status"])

    return collect_feeds(
        feeds=feeds,
        bucket=bucket,
        gbfs_url=gbfs_url,
        max_feed_age_seconds=max_feed_age_seconds,
    )
