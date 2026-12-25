"""Incremental S3-to-DuckDB raw loader with manifest tracking and full rebuild CLI."""

from __future__ import annotations

import argparse
import gzip
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import duckdb

from velib_pipeline.config import Settings
from velib_pipeline.schemas import (
    ParsedFeed,
    extract_partition_date_from_key,
    parse_station_information,
    parse_station_status,
)

FEEDS = ("station_status", "station_information")


@dataclass(frozen=True)
class SyncResult:
    """Summary of an S3-to-local incremental sync."""

    listed: int
    downloaded: int
    skipped: int


@dataclass(frozen=True)
class LoadResult:
    """Summary of a local-raw-to-DuckDB load."""

    rebuilt: bool
    files_discovered: int
    files_loaded: int
    files_skipped: int
    rows_loaded_by_feed: dict[str, int]
    reconciliation: dict[str, Any]


def _date_in_range(value: date, date_from: date | None, date_to: date | None) -> bool:
    if date_from is not None and value < date_from:
        return False
    if date_to is not None and value > date_to:
        return False
    return True


def sync_s3_raw(
    bucket: str,
    raw_local_dir: Path,
    *,
    profile: str | None = "velib",
    region: str = "eu-north-1",
    date_from: date | None = None,
    date_to: date | None = None,
    s3_client: Any | None = None,
) -> SyncResult:
    """Incrementally download new ``raw/{feed}/`` gzipped snapshots from S3."""
    if not bucket:
        raise ValueError(
            "S3 bucket name is required when syncing (set VELIB_S3_BUCKET or --bucket)"
        )

    if s3_client is None:
        session = boto3.Session(profile_name=profile, region_name=region)
        s3_client = session.client("s3")

    paginator = s3_client.get_paginator("list_objects_v2")
    listed = 0
    downloaded = 0
    skipped = 0

    for feed_name in FEEDS:
        prefix = f"raw/{feed_name}/"
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                s3_key: str = obj["Key"]
                if not s3_key.endswith(".json.gz"):
                    continue
                if date_from is not None or date_to is not None:
                    part_date = extract_partition_date_from_key(s3_key)
                    if not _date_in_range(part_date, date_from, date_to):
                        continue

                listed += 1
                dest = raw_local_dir / Path(s3_key)
                if dest.exists() and dest.stat().st_size == obj["Size"]:
                    skipped += 1
                    continue

                dest.parent.mkdir(parents=True, exist_ok=True)
                s3_client.download_file(bucket, s3_key, str(dest))
                downloaded += 1

    return SyncResult(listed=listed, downloaded=downloaded, skipped=skipped)


def init_raw_schema(con: duckdb.DuckDBPyConnection) -> None:
    """Create the ``raw`` schema and base tables if they do not exist."""
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.ingestion_manifest (
            s3_key VARCHAR PRIMARY KEY,
            feed_name VARCHAR NOT NULL,
            feed_last_updated_utc TIMESTAMPTZ NOT NULL,
            partition_date DATE NOT NULL,
            row_count INTEGER NOT NULL,
            file_size_bytes BIGINT NOT NULL,
            loaded_at_utc TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.station_status (
            feed_last_updated_utc TIMESTAMPTZ NOT NULL,
            station_id BIGINT NOT NULL,
            station_code VARCHAR NOT NULL,
            num_bikes_available INTEGER NOT NULL,
            num_mechanical_available INTEGER NOT NULL,
            num_ebike_available INTEGER NOT NULL,
            num_docks_available INTEGER NOT NULL,
            is_installed TINYINT NOT NULL,
            is_renting TINYINT NOT NULL,
            is_returning TINYINT NOT NULL,
            last_reported_utc TIMESTAMPTZ NOT NULL,
            station_opening_hours VARCHAR,
            source_key VARCHAR NOT NULL,
            PRIMARY KEY (feed_last_updated_utc, station_id)
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.station_information (
            feed_last_updated_utc TIMESTAMPTZ NOT NULL,
            station_id BIGINT NOT NULL,
            station_code VARCHAR NOT NULL,
            name VARCHAR NOT NULL,
            lat DOUBLE NOT NULL,
            lon DOUBLE NOT NULL,
            capacity INTEGER NOT NULL,
            has_credit_card_terminal BOOLEAN NOT NULL,
            station_opening_hours VARCHAR,
            source_key VARCHAR NOT NULL,
            PRIMARY KEY (feed_last_updated_utc, station_id)
        )
        """
    )


def _insert_station_status(con: duckdb.DuckDBPyConnection, parsed: ParsedFeed) -> None:
    rows = parsed.rows
    con.execute(
        "DELETE FROM raw.station_status WHERE feed_last_updated_utc = ?",
        [parsed.feed_last_updated_utc],
    )
    con.execute(
        """
        INSERT INTO raw.station_status (
            feed_last_updated_utc,
            station_id,
            station_code,
            num_bikes_available,
            num_mechanical_available,
            num_ebike_available,
            num_docks_available,
            is_installed,
            is_renting,
            is_returning,
            last_reported_utc,
            station_opening_hours,
            source_key
        )
        SELECT
            UNNEST(?::TIMESTAMPTZ[]),
            UNNEST(?::BIGINT[]),
            UNNEST(?::VARCHAR[]),
            UNNEST(?::INTEGER[]),
            UNNEST(?::INTEGER[]),
            UNNEST(?::INTEGER[]),
            UNNEST(?::INTEGER[]),
            UNNEST(?::TINYINT[]),
            UNNEST(?::TINYINT[]),
            UNNEST(?::TINYINT[]),
            UNNEST(?::TIMESTAMPTZ[]),
            UNNEST(?::VARCHAR[]),
            UNNEST(?::VARCHAR[])
        """,
        [
            [r["feed_last_updated_utc"] for r in rows],
            [r["station_id"] for r in rows],
            [r["station_code"] for r in rows],
            [r["num_bikes_available"] for r in rows],
            [r["num_mechanical_available"] for r in rows],
            [r["num_ebike_available"] for r in rows],
            [r["num_docks_available"] for r in rows],
            [r["is_installed"] for r in rows],
            [r["is_renting"] for r in rows],
            [r["is_returning"] for r in rows],
            [r["last_reported_utc"] for r in rows],
            [r["station_opening_hours"] for r in rows],
            [r["source_key"] for r in rows],
        ],
    )


def _insert_station_information(con: duckdb.DuckDBPyConnection, parsed: ParsedFeed) -> None:
    rows = parsed.rows
    con.execute(
        "DELETE FROM raw.station_information WHERE feed_last_updated_utc = ?",
        [parsed.feed_last_updated_utc],
    )
    con.execute(
        """
        INSERT INTO raw.station_information (
            feed_last_updated_utc,
            station_id,
            station_code,
            name,
            lat,
            lon,
            capacity,
            has_credit_card_terminal,
            station_opening_hours,
            source_key
        )
        SELECT
            UNNEST(?::TIMESTAMPTZ[]),
            UNNEST(?::BIGINT[]),
            UNNEST(?::VARCHAR[]),
            UNNEST(?::VARCHAR[]),
            UNNEST(?::DOUBLE[]),
            UNNEST(?::DOUBLE[]),
            UNNEST(?::INTEGER[]),
            UNNEST(?::BOOLEAN[]),
            UNNEST(?::VARCHAR[]),
            UNNEST(?::VARCHAR[])
        """,
        [
            [r["feed_last_updated_utc"] for r in rows],
            [r["station_id"] for r in rows],
            [r["station_code"] for r in rows],
            [r["name"] for r in rows],
            [r["lat"] for r in rows],
            [r["lon"] for r in rows],
            [r["capacity"] for r in rows],
            [r["has_credit_card_terminal"] for r in rows],
            [r["station_opening_hours"] for r in rows],
            [r["source_key"] for r in rows],
        ],
    )


def reconcile_raw_counts(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Verify ``raw.ingestion_manifest`` row sums match table row counts per feed."""
    manifest_rows = dict(
        con.execute(
            """
            SELECT feed_name, COALESCE(SUM(row_count), 0)::BIGINT
            FROM raw.ingestion_manifest
            GROUP BY feed_name
            """
        ).fetchall()
    )
    manifest_files = dict(
        con.execute(
            """
            SELECT feed_name, COUNT(*)::BIGINT
            FROM raw.ingestion_manifest
            GROUP BY feed_name
            """
        ).fetchall()
    )
    report: dict[str, Any] = {}
    for feed_name in FEEDS:
        expected = int(manifest_rows.get(feed_name, 0))
        files = int(manifest_files.get(feed_name, 0))
        actual = int(con.execute(f"SELECT COUNT(*) FROM raw.{feed_name}").fetchone()[0])
        matched = expected == actual
        report[feed_name] = {
            "manifest_files": files,
            "manifest_row_sum": expected,
            "table_row_count": actual,
            "matched": matched,
        }
        if not matched:
            raise RuntimeError(
                f"Reconciliation mismatch for raw.{feed_name}: "
                f"manifest sum={expected} vs table count={actual}"
            )
    return report


def _discover_local_files(
    raw_local_dir: Path,
    date_from: date | None,
    date_to: date | None,
) -> list[tuple[str, str, Path]]:
    discovered: list[tuple[str, str, Path]] = []
    for feed_name in FEEDS:
        feed_dir = raw_local_dir / "raw" / feed_name
        if not feed_dir.exists():
            continue
        for file_path in sorted(feed_dir.rglob("*.json.gz")):
            rel_key = file_path.relative_to(raw_local_dir).as_posix()
            if date_from is not None or date_to is not None:
                part_date = extract_partition_date_from_key(rel_key)
                if not _date_in_range(part_date, date_from, date_to):
                    continue
            discovered.append((feed_name, rel_key, file_path))
    return discovered


def load_raw_directory(
    raw_local_dir: Path,
    db_path: Path,
    *,
    rebuild: bool = False,
    date_from: date | None = None,
    date_to: date | None = None,
) -> LoadResult:
    """Incrementally load validated local gzipped GBFS snapshots into DuckDB."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    discovered = _discover_local_files(raw_local_dir, date_from, date_to)

    rows_loaded_by_feed = {feed: 0 for feed in FEEDS}
    files_loaded = 0
    files_skipped = 0

    with duckdb.connect(str(db_path)) as con:
        if rebuild:
            con.execute("DROP TABLE IF EXISTS raw.station_status")
            con.execute("DROP TABLE IF EXISTS raw.station_information")
            con.execute("DROP TABLE IF EXISTS raw.ingestion_manifest")

        init_raw_schema(con)

        loaded_keys = {
            row[0] for row in con.execute("SELECT s3_key FROM raw.ingestion_manifest").fetchall()
        }

        for feed_name, rel_key, file_path in discovered:
            if rel_key in loaded_keys:
                files_skipped += 1
                continue

            raw_bytes = gzip.decompress(file_path.read_bytes())
            if feed_name == "station_status":
                parsed = parse_station_status(raw_bytes, rel_key)
            else:
                parsed = parse_station_information(raw_bytes, rel_key)

            file_size = file_path.stat().st_size
            loaded_at = datetime.now(tz=UTC)

            con.execute("BEGIN TRANSACTION")
            try:
                if feed_name == "station_status":
                    _insert_station_status(con, parsed)
                else:
                    _insert_station_information(con, parsed)

                con.execute(
                    """
                    INSERT INTO raw.ingestion_manifest (
                        s3_key,
                        feed_name,
                        feed_last_updated_utc,
                        partition_date,
                        row_count,
                        file_size_bytes,
                        loaded_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        rel_key,
                        feed_name,
                        parsed.feed_last_updated_utc,
                        parsed.partition_date,
                        len(parsed.rows),
                        file_size,
                        loaded_at,
                    ],
                )
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise

            files_loaded += 1
            rows_loaded_by_feed[feed_name] += len(parsed.rows)
            loaded_keys.add(rel_key)

        reconciliation = reconcile_raw_counts(con)

    return LoadResult(
        rebuilt=rebuild,
        files_discovered=len(discovered),
        files_loaded=files_loaded,
        files_skipped=files_skipped,
        rows_loaded_by_feed=rows_loaded_by_feed,
        reconciliation=reconciliation,
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(
        description="Sync raw Velib' GBFS snapshots from S3 and load incrementally into DuckDB."
    )
    parser.add_argument(
        "--sync",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Sync new raw files from S3 before loading (default: --sync).",
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="Drop and rebuild raw DuckDB tables from all local raw files.",
    )
    parser.add_argument("--date-from", type=date.fromisoformat, default=None)
    parser.add_argument("--date-to", type=date.fromisoformat, default=None)
    parser.add_argument("--raw-dir", type=Path, default=settings.raw_local_dir)
    parser.add_argument("--db-path", type=Path, default=settings.duckdb_path)
    parser.add_argument("--bucket", type=str, default=settings.s3_bucket)
    parser.add_argument("--profile", type=str, default=settings.aws_profile)
    parser.add_argument("--region", type=str, default=settings.aws_region)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``velib-load``."""
    args = _parse_args(argv)
    output: dict[str, Any] = {}

    if args.sync:
        sync_res = sync_s3_raw(
            bucket=args.bucket,
            raw_local_dir=args.raw_dir,
            profile=args.profile,
            region=args.region,
            date_from=args.date_from,
            date_to=args.date_to,
        )
        output["sync"] = {
            "listed": sync_res.listed,
            "downloaded": sync_res.downloaded,
            "skipped": sync_res.skipped,
        }

    load_res = load_raw_directory(
        raw_local_dir=args.raw_dir,
        db_path=args.db_path,
        rebuild=args.rebuild,
        date_from=args.date_from,
        date_to=args.date_to,
    )
    output["load"] = {
        "rebuilt": load_res.rebuilt,
        "files_discovered": load_res.files_discovered,
        "files_loaded": load_res.files_loaded,
        "files_skipped": load_res.files_skipped,
        "rows_loaded_by_feed": load_res.rows_loaded_by_feed,
    }
    output["reconciliation"] = load_res.reconciliation

    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
