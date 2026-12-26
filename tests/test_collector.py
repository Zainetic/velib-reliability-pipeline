"""Offline unit tests for the Vélib’ GBFS Lambda collector."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from collector import handler

GBFS_URL = handler.DEFAULT_GBFS_URL
STATUS_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"
)
INFO_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json"
SAMPLE_EPOCH = 1798229700  # 2026-12-25T20:15:00Z
SAMPLE_NOW = datetime(2026, 12, 25, 20, 16, 0, tzinfo=UTC)


def _gbfs_bytes() -> bytes:
    return json.dumps(
        {
            "lastUpdatedOther": SAMPLE_EPOCH,
            "ttl": 3600,
            "data": {
                "en": {
                    "feeds": [
                        {"name": "station_information", "url": INFO_URL},
                        {"name": "station_status", "url": STATUS_URL},
                    ]
                }
            },
        }
    ).encode("utf-8")


def _status_bytes(last_updated: Any = SAMPLE_EPOCH, stations: list[Any] | None = None) -> bytes:
    if stations is None:
        stations = [
            {
                "station_id": 213688169,
                "num_bikes_available": 6,
                "numBikesAvailable": 6,
                "num_bikes_available_types": [{"mechanical": 3}, {"ebike": 3}],
                "num_docks_available": 29,
                "numDocksAvailable": 29,
                "is_installed": 1,
                "is_returning": 1,
                "is_renting": 1,
                "last_reported": SAMPLE_EPOCH - 1800,
                "stationCode": "16107",
                "station_opening_hours": None,
            }
        ]
    return json.dumps(
        {"lastUpdatedOther": last_updated, "ttl": 3600, "data": {"stations": stations}}
    ).encode("utf-8")


def _info_bytes(last_updated: Any = SAMPLE_EPOCH, stations: list[Any] | None = None) -> bytes:
    if stations is None:
        stations = [
            {
                "station_id": 213688169,
                "stationCode": "16107",
                "name": "Benjamin Godard - Victor Hugo",
                "lat": 48.865983,
                "lon": 2.275725,
                "capacity": 35,
                "station_opening_hours": None,
            }
        ]
    return json.dumps(
        {"lastUpdatedOther": last_updated, "ttl": 3600, "data": {"stations": stations}}
    ).encode("utf-8")


class FakeS3Client:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)


def _make_fetcher(mapping: dict[str, bytes]):
    def _fetch(url: str) -> bytes:
        if url not in mapping:
            raise AssertionError(f"Unexpected URL fetched: {url}")
        return mapping[url]

    return _fetch


def test_collect_both_feeds_preserves_raw_bytes_and_metadata() -> None:
    status_raw = _status_bytes()
    info_raw = _info_bytes()
    s3 = FakeS3Client()

    result = handler.collect_feeds(
        feeds=["station_status", "station_information"],
        bucket="velib-reliability-test",
        gbfs_url=GBFS_URL,
        max_feed_age_seconds=900,
        fetcher=_make_fetcher(
            {GBFS_URL: _gbfs_bytes(), STATUS_URL: status_raw, INFO_URL: info_raw}
        ),
        s3_client=s3,
        now_fn=lambda: SAMPLE_NOW,
    )

    assert len(result["archived"]) == 2
    assert len(s3.calls) == 2

    status_call, info_call = s3.calls
    assert status_call["Bucket"] == "velib-reliability-test"
    assert (
        status_call["Key"]
        == "raw/station_status/dt=2026-12-25/station_status_20261225T201500Z.json.gz"
    )
    assert status_call["ContentType"] == "application/json"
    assert status_call["ContentEncoding"] == "gzip"
    assert gzip.decompress(status_call["Body"]) == status_raw
    assert status_call["Metadata"] == {
        "fetched_at_utc": "2026-12-25T20:16:00Z",
        "feed_last_updated": str(SAMPLE_EPOCH),
        "feed_age_seconds": "60",
        "station_count": "1",
        "raw_bytes": str(len(status_raw)),
        "gzip_bytes": str(len(status_call["Body"])),
        "source_url": STATUS_URL,
    }

    assert (
        info_call["Key"]
        == "raw/station_information/dt=2026-12-25/station_information_20261225T201500Z.json.gz"
    )
    assert gzip.decompress(info_call["Body"]) == info_raw
    assert info_call["Metadata"]["source_url"] == INFO_URL


def test_collect_is_idempotent_for_same_last_updated() -> None:
    status_raw = _status_bytes()
    s3 = FakeS3Client()
    fetcher = _make_fetcher({GBFS_URL: _gbfs_bytes(), STATUS_URL: status_raw})

    for _ in range(2):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            fetcher=fetcher,
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )

    assert len(s3.calls) == 2
    assert s3.calls[0]["Key"] == s3.calls[1]["Key"]
    assert gzip.decompress(s3.calls[0]["Body"]) == gzip.decompress(s3.calls[1]["Body"])


@pytest.mark.parametrize(
    "bad_last_updated",
    [None, "1798229700", True, 0, -1],
)
def test_validate_rejects_invalid_last_updated(bad_last_updated: Any) -> None:
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="lastUpdatedOther"):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher(
                {GBFS_URL: _gbfs_bytes(), STATUS_URL: _status_bytes(last_updated=bad_last_updated)}
            ),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_validate_rejects_empty_stations_list() -> None:
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="non-empty list"):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher(
                {GBFS_URL: _gbfs_bytes(), STATUS_URL: _status_bytes(stations=[])}
            ),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_validate_rejects_missing_status_field() -> None:
    bad_station = {
        "station_id": 1,
        "num_docks_available": 10,
        "num_bikes_available_types": [{"mechanical": 1}],
        "is_installed": 1,
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": SAMPLE_EPOCH,
    }
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="num_bikes_available"):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher(
                {GBFS_URL: _gbfs_bytes(), STATUS_URL: _status_bytes(stations=[bad_station])}
            ),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_validate_rejects_missing_info_field() -> None:
    bad_station = {
        "station_id": 1,
        "name": "Test Station",
        "lat": 48.85,
        "lon": 2.35,
    }
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="capacity"):
        handler.collect_feeds(
            feeds=["station_information"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher(
                {GBFS_URL: _gbfs_bytes(), INFO_URL: _info_bytes(stations=[bad_station])}
            ),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_validate_rejects_malformed_gbfs() -> None:
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="gbfs.json"):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher({GBFS_URL: b"{not-json"}),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_rejects_unknown_feed_name() -> None:
    s3 = FakeS3Client()
    with pytest.raises(handler.SchemaValidationError, match="Unsupported feed"):
        handler.collect_feeds(
            feeds=["free_bike_status"],
            bucket="velib-reliability-test",
            fetcher=_make_fetcher({}),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )
    assert s3.calls == []


def test_stale_feed_is_archived_before_raising() -> None:
    stale_epoch = SAMPLE_EPOCH - 1200  # 20 minutes old vs 15-min limit
    status_raw = _status_bytes(last_updated=stale_epoch)
    s3 = FakeS3Client()

    with pytest.raises(handler.StaleFeedError, match="station_status"):
        handler.collect_feeds(
            feeds=["station_status"],
            bucket="velib-reliability-test",
            max_feed_age_seconds=900,
            fetcher=_make_fetcher({GBFS_URL: _gbfs_bytes(), STATUS_URL: status_raw}),
            s3_client=s3,
            now_fn=lambda: SAMPLE_NOW,
        )

    assert len(s3.calls) == 1
    assert gzip.decompress(s3.calls[0]["Body"]) == status_raw
    assert int(s3.calls[0]["Metadata"]["feed_age_seconds"]) > 900


def test_lambda_handler_reads_env_and_defaults_feeds(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def _fake_collect_feeds(**kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        return {"bucket": kwargs["bucket"], "archived": []}

    monkeypatch.setenv("S3_BUCKET", "velib-reliability-raw-example")
    monkeypatch.setenv("GBFS_URL", "https://example.com/gbfs.json")
    monkeypatch.setenv("MAX_FEED_AGE_SECONDS", "600")
    monkeypatch.setattr(handler, "collect_feeds", _fake_collect_feeds)

    result = handler.lambda_handler({}, None)

    assert result == {"bucket": "velib-reliability-raw-example", "archived": []}
    assert captured == {
        "feeds": ["station_status"],
        "bucket": "velib-reliability-raw-example",
        "gbfs_url": "https://example.com/gbfs.json",
        "max_feed_age_seconds": 600,
    }
