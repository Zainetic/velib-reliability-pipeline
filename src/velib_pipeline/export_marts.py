"""Export analytical DuckDB mart tables to ZSTD Parquet files for Power BI."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from velib_pipeline.config import Settings

EXPORT_TABLES: tuple[str, ...] = (
    "dim_station",
    "dim_date",
    "mart_overview_daily",
    "mart_station_reliability",
    "mart_hourly_patterns",
    "mart_weather_holiday_hourly",
    "mart_data_coverage_daily",
    "mart_interval_timeline",
)

ATTRIBUTIONS: tuple[dict[str, str], ...] = (
    {
        "source": "Vélib’ Métropole GBFS",
        "license": "ODbL",
        "url": "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json",
    },
    {
        "source": "Open-Meteo (non-commercial free tier, < 10,000 req/day)",
        "license": "CC-BY 4.0",
        "url": "https://open-meteo.com/",
    },
    {
        "source": "French public holidays (calendrier.api.gouv.fr)",
        "license": "Licence Ouverte",
        "url": "https://calendrier.api.gouv.fr/",
    },
    {
        "source": "Paris (Zone C) school holidays (data.education.gouv.fr)",
        "license": "Licence Ouverte",
        "url": "https://data.education.gouv.fr/",
    },
)


def _export_single_table(
    con: duckdb.DuckDBPyConnection, table_name: str, parquet_dir: Path
) -> dict[str, Any]:
    dest = parquet_dir / f"{table_name}.parquet"
    tmp_dest = parquet_dir / f"{table_name}.parquet.tmp"

    expected_rows = int(con.execute(f"SELECT COUNT(*) FROM marts.{table_name}").fetchone()[0])
    tmp_posix = tmp_dest.resolve().as_posix().replace("'", "''")
    con.execute(
        f"COPY (SELECT * FROM marts.{table_name}) TO '{tmp_posix}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )

    verified_rows = int(
        con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(tmp_dest)]).fetchone()[0]
    )
    if verified_rows != expected_rows:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(
            f"Parquet export row mismatch for marts.{table_name}: "
            f"duckdb={expected_rows} vs parquet={verified_rows}"
        )

    tmp_dest.replace(dest)
    return {
        "table": f"marts.{table_name}",
        "parquet_file": f"parquet/{table_name}.parquet",
        "row_count": verified_rows,
        "file_size_bytes": dest.stat().st_size,
    }


def export_marts_to_parquet(db_path: Path, export_dir: Path) -> dict[str, Any]:
    """Export all Power BI serving marts atomically to ZSTD Parquet + manifest JSON."""
    parquet_dir = export_dir / "parquet"
    parquet_dir.mkdir(parents=True, exist_ok=True)

    exported_tables: list[dict[str, Any]] = []
    with duckdb.connect(str(db_path), read_only=True) as con:
        for table_name in EXPORT_TABLES:
            exported_tables.append(_export_single_table(con, table_name, parquet_dir))

        cov_row = con.execute(
            """
            SELECT
                COUNT(*)::BIGINT,
                COALESCE(SUM(CASE WHEN is_observed THEN 1 ELSE 0 END), 0)::BIGINT,
                COALESCE(SUM(CASE WHEN NOT is_observed THEN 1 ELSE 0 END), 0)::BIGINT,
                MIN(slot_utc),
                MAX(slot_utc)
            FROM marts.mart_interval_timeline
            """
        ).fetchone()

        exclusion_rows = con.execute(
            """
            SELECT exclusion_reason, COUNT(*)::BIGINT
            FROM marts.mart_station_reliability
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()

        fact_bounds = con.execute(
            """
            SELECT COUNT(*)::BIGINT, MIN(feed_last_updated_utc), MAX(feed_last_updated_utc)
            FROM marts.fct_station_availability
            """
        ).fetchone()

    expected_slots = int(cov_row[0] or 0)
    observed_slots = int(cov_row[1] or 0)
    missing_slots = int(cov_row[2] or 0)

    manifest: dict[str, Any] = {
        "exported_at_utc": datetime.now(tz=UTC).isoformat(),
        "db_path": db_path.as_posix(),
        "tables": exported_tables,
        "coverage_summary": {
            "expected_slots": expected_slots,
            "observed_slots": observed_slots,
            "missing_slots": missing_slots,
            "interval_coverage_pct": (
                round(observed_slots / expected_slots, 4) if expected_slots > 0 else 0.0
            ),
            "first_slot_utc": cov_row[3].astimezone(UTC).isoformat() if cov_row[3] else None,
            "last_slot_utc": cov_row[4].astimezone(UTC).isoformat() if cov_row[4] else None,
            "fact_row_count": int(fact_bounds[0] or 0),
            "first_feed_utc": (
                fact_bounds[1].astimezone(UTC).isoformat() if fact_bounds[1] else None
            ),
            "last_feed_utc": fact_bounds[2].astimezone(UTC).isoformat() if fact_bounds[2] else None,
        },
        "station_exclusion_summary": {reason: int(count) for reason, count in exclusion_rows},
        "attributions": list(ATTRIBUTIONS),
    }

    manifest_path = export_dir / "export_manifest.json"
    manifest_tmp = export_dir / "export_manifest.json.tmp"
    manifest_tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    manifest_tmp.replace(manifest_path)

    return manifest


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(
        description="Export DuckDB analytical marts to ZSTD Parquet files for Power BI."
    )
    parser.add_argument("--db-path", type=Path, default=settings.duckdb_path)
    parser.add_argument("--export-dir", type=Path, default=settings.export_dir)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for ``velib-export``."""
    args = _parse_args(argv)
    manifest = export_marts_to_parquet(db_path=args.db_path, export_dir=args.export_dir)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
