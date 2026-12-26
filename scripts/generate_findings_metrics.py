"""Reproducible SQL query runner generating every metric cited in README.md and FINDINGS.md."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb


def _pq(parquet_dir: Path, name: str) -> str:
    return (parquet_dir / f"{name}.parquet").resolve().as_posix().replace("'", "''")


def _rows_as_dicts(cur: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    cols = [desc[0] for desc in cur.description]
    out: list[dict[str, Any]] = []
    for row in cur.fetchall():
        record: dict[str, Any] = {}
        for col, val in zip(cols, row, strict=True):
            if hasattr(val, "isoformat"):
                record[col] = val.isoformat()
            else:
                record[col] = val
        out.append(record)
    return out


def generate_findings_report(db_path: Path, parquet_dir: Path) -> dict[str, Any]:
    """Run all 8 named findings queries against exported Parquet marts and DuckDB."""
    ov = _pq(parquet_dir, "mart_overview_daily")
    st = _pq(parquet_dir, "mart_station_reliability")
    hr = _pq(parquet_dir, "mart_hourly_patterns")
    wh = _pq(parquet_dir, "mart_weather_holiday_hourly")
    cv = _pq(parquet_dir, "mart_data_coverage_daily")
    tl = _pq(parquet_dir, "mart_interval_timeline")

    with duckdb.connect(str(db_path), read_only=True) as con:
        q1_daily = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    date_paris,
                    day_name,
                    day_type,
                    expected_slots,
                    observed_slots,
                    missing_slots,
                    interval_coverage_pct,
                    operating_station_count,
                    excluded_non_operating_station_count,
                    total_snapshots,
                    operating_snapshots,
                    empty_rate_total,
                    empty_rate_mechanical,
                    empty_rate_ebike,
                    full_rate,
                    unavailability_rate,
                    stale_rate_installed,
                    capacity_mismatch_rate
                FROM read_parquet('{ov}')
                ORDER BY date_paris
                """
            )
        )
        q1_overall = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    COUNT(*)::BIGINT AS days_observed,
                    SUM(expected_slots)::BIGINT AS expected_slots,
                    SUM(observed_slots)::BIGINT AS observed_slots,
                    SUM(missing_slots)::BIGINT AS missing_slots,
                    ROUND(SUM(observed_slots) * 1.0 / NULLIF(SUM(expected_slots), 0), 4)
                        AS interval_coverage_pct,
                    SUM(total_snapshots)::BIGINT AS total_snapshots,
                    SUM(operating_snapshots)::BIGINT AS operating_snapshots,
                    ROUND(SUM(empty_total_snapshots) * 1.0 / NULLIF(SUM(renting_snapshots), 0), 4)
                        AS empty_rate_total,
                    ROUND(
                        SUM(empty_mechanical_snapshots) * 1.0 / NULLIF(SUM(renting_snapshots), 0), 4
                    ) AS empty_rate_mechanical,
                    ROUND(SUM(empty_ebike_snapshots) * 1.0 / NULLIF(SUM(renting_snapshots), 0), 4)
                        AS empty_rate_ebike,
                    ROUND(SUM(full_snapshots) * 1.0 / NULLIF(SUM(returning_snapshots), 0), 4)
                        AS full_rate,
                    ROUND(
                        SUM(unavailable_snapshots) * 1.0 / NULLIF(SUM(operating_snapshots), 0), 4
                    ) AS unavailability_rate,
                    ROUND(
                        SUM(stale_installed_snapshots) * 1.0 / NULLIF(SUM(installed_snapshots), 0),
                        4,
                    ) AS stale_rate_installed,
                    ROUND(
                        SUM(capacity_mismatch_snapshots) * 1.0
                        / NULLIF(SUM(capacity_checked_snapshots), 0),
                        4,
                    ) AS capacity_mismatch_rate
                FROM read_parquet('{ov}')
                """
            )
        )[0]

        q2_exclusions = _rows_as_dicts(
            con.execute(
                f"""
                SELECT exclusion_reason, COUNT(*)::BIGINT AS station_count
                FROM read_parquet('{st}')
                GROUP BY 1
                ORDER BY 1
                """
            )
        )

        q3_top10 = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    priority_rank,
                    station_code,
                    station_name,
                    capacity,
                    empty_rate_total,
                    empty_rate_mechanical,
                    empty_rate_ebike,
                    full_rate,
                    unavailability_rate,
                    priority_score,
                    operating_coverage_pct,
                    CASE
                        WHEN full_rate > empty_rate_total AND empty_rate_total = 0 THEN 'full_only'
                        WHEN empty_rate_total > full_rate AND full_rate = 0 THEN 'empty_only'
                        WHEN full_rate > empty_rate_total THEN 'primarily_full'
                        WHEN empty_rate_total > full_rate THEN 'primarily_empty'
                        ELSE 'balanced'
                    END AS dominant_issue
                FROM read_parquet('{st}')
                WHERE is_eligible_for_ranking
                ORDER BY priority_rank
                LIMIT 10
                """
            )
        )

        q4_split = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    COUNT(*)::BIGINT AS eligible_stations,
                    SUM(CASE WHEN empty_rate_total >= 0.20 THEN 1 ELSE 0 END)::BIGINT
                        AS stations_empty_ge_20pct,
                    SUM(CASE WHEN full_rate >= 0.20 THEN 1 ELSE 0 END)::BIGINT
                        AS stations_full_ge_20pct,
                    SUM(CASE WHEN empty_rate_mechanical >= 0.50 THEN 1 ELSE 0 END)::BIGINT
                        AS stations_mech_empty_ge_50pct,
                    SUM(CASE WHEN empty_rate_ebike >= 0.50 THEN 1 ELSE 0 END)::BIGINT
                        AS stations_ebike_empty_ge_50pct,
                    SUM(empty_total_snapshots)::BIGINT AS total_empty_snapshots,
                    SUM(full_snapshots)::BIGINT AS total_full_snapshots,
                    SUM(unavailable_snapshots)::BIGINT AS total_unavailable_snapshots,
                    ROUND(
                        SUM(empty_total_snapshots) * 1.0
                        / NULLIF(SUM(empty_total_snapshots) + SUM(full_snapshots), 0),
                        4,
                    ) AS share_empty_of_empty_plus_full,
                    ROUND(
                        SUM(full_snapshots) * 1.0
                        / NULLIF(SUM(empty_total_snapshots) + SUM(full_snapshots), 0),
                        4,
                    ) AS share_full_of_empty_plus_full
                FROM read_parquet('{st}')
                WHERE is_eligible_for_ranking
                """
            )
        )[0]

        q5_worst = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    day_type,
                    paris_hour,
                    n_distinct_days,
                    n_distinct_snapshots,
                    empty_rate_total,
                    empty_rate_mechanical,
                    empty_rate_ebike,
                    full_rate,
                    unavailability_rate
                FROM read_parquet('{hr}')
                ORDER BY unavailability_rate DESC, day_type, paris_hour
                LIMIT 5
                """
            )
        )
        q5_best = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    day_type,
                    paris_hour,
                    n_distinct_days,
                    n_distinct_snapshots,
                    empty_rate_total,
                    empty_rate_mechanical,
                    empty_rate_ebike,
                    full_rate,
                    unavailability_rate
                FROM read_parquet('{hr}')
                ORDER BY unavailability_rate ASC, day_type, paris_hour
                LIMIT 5
                """
            )
        )

        q6_by_category = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    weather_category,
                    COUNT(*)::BIGINT AS n_hours,
                    SUM(operating_snapshots)::BIGINT AS operating_snapshots,
                    ROUND(SUM(empty_total_snapshots) * 1.0 / NULLIF(SUM(renting_snapshots), 0), 4)
                        AS empty_rate_total,
                    ROUND(SUM(full_snapshots) * 1.0 / NULLIF(SUM(returning_snapshots), 0), 4)
                        AS full_rate,
                    ROUND(
                        SUM(unavailable_snapshots) * 1.0 / NULLIF(SUM(operating_snapshots), 0), 4
                    ) AS unavailability_rate
                FROM read_parquet('{wh}')
                GROUP BY 1
                ORDER BY n_hours DESC, weather_category
                """
            )
        )
        q6_by_precip = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    COALESCE(is_precipitating, FALSE) AS is_precipitating,
                    COUNT(*)::BIGINT AS n_hours,
                    SUM(operating_snapshots)::BIGINT AS operating_snapshots,
                    ROUND(SUM(empty_total_snapshots) * 1.0 / NULLIF(SUM(renting_snapshots), 0), 4)
                        AS empty_rate_total,
                    ROUND(SUM(full_snapshots) * 1.0 / NULLIF(SUM(returning_snapshots), 0), 4)
                        AS full_rate,
                    ROUND(
                        SUM(unavailable_snapshots) * 1.0 / NULLIF(SUM(operating_snapshots), 0), 4
                    ) AS unavailability_rate
                FROM read_parquet('{wh}')
                GROUP BY 1
                ORDER BY 1
                """
            )
        )

        q7_intervals = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    MIN(slot_utc) AS first_slot_utc,
                    MAX(slot_utc) AS last_slot_utc,
                    MIN(slot_paris) AS first_slot_paris,
                    MAX(slot_paris) AS last_slot_paris,
                    COUNT(*)::BIGINT AS expected_slots,
                    SUM(CASE WHEN is_observed THEN 1 ELSE 0 END)::BIGINT AS observed_slots,
                    SUM(CASE WHEN NOT is_observed THEN 1 ELSE 0 END)::BIGINT AS missing_slots,
                    ROUND(
                        SUM(CASE WHEN is_observed THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0), 4
                    ) AS coverage_pct
                FROM read_parquet('{tl}')
                """
            )
        )[0]
        q7_daily_cov = _rows_as_dicts(
            con.execute(
                f"""
                SELECT
                    slot_date_paris,
                    expected_slots,
                    observed_slots,
                    missing_slots,
                    interval_coverage_pct,
                    meets_min_coverage,
                    avg_stations_observed,
                    stale_rate_installed,
                    capacity_mismatch_rate
                FROM read_parquet('{cv}')
                ORDER BY slot_date_paris
                """
            )
        )
        q7_capacity = _rows_as_dicts(
            con.execute(
                """
                SELECT
                    COUNT(bikes_plus_docks_minus_capacity)::BIGINT AS capacity_checked_rows,
                    SUM(CASE WHEN bikes_plus_docks_minus_capacity < 0 THEN 1 ELSE 0 END)::BIGINT
                        AS below_capacity_rows,
                    SUM(CASE WHEN bikes_plus_docks_minus_capacity > 0 THEN 1 ELSE 0 END)::BIGINT
                        AS above_capacity_rows,
                    SUM(CASE WHEN bikes_plus_docks_minus_capacity = 0 THEN 1 ELSE 0 END)::BIGINT
                        AS exact_match_rows,
                    ROUND(
                        SUM(CASE WHEN bikes_plus_docks_minus_capacity != 0 THEN 1 ELSE 0 END) * 1.0
                        / NULLIF(COUNT(bikes_plus_docks_minus_capacity), 0),
                        4,
                    ) AS mismatch_pct,
                    ROUND(
                        SUM(CASE WHEN bikes_plus_docks_minus_capacity < 0 THEN 1 ELSE 0 END) * 1.0
                        / NULLIF(COUNT(bikes_plus_docks_minus_capacity), 0),
                        4,
                    ) AS below_capacity_pct,
                    ROUND(
                        SUM(CASE WHEN bikes_plus_docks_minus_capacity > 0 THEN 1 ELSE 0 END) * 1.0
                        / NULLIF(COUNT(bikes_plus_docks_minus_capacity), 0),
                        4,
                    ) AS above_capacity_pct
                FROM marts.fct_station_availability
                """
            )
        )[0]

        q8_lag = _rows_as_dicts(
            con.execute(
                """
                SELECT
                    COUNT(*)::BIGINT AS installed_rows,
                    ROUND(QUANTILE_CONT(last_reported_age_seconds, 0.50) / 60.0, 1) AS p50_min,
                    ROUND(QUANTILE_CONT(last_reported_age_seconds, 0.90) / 60.0, 1) AS p90_min,
                    ROUND(QUANTILE_CONT(last_reported_age_seconds, 0.95) / 60.0, 1) AS p95_min,
                    ROUND(QUANTILE_CONT(last_reported_age_seconds, 0.99) / 60.0, 1) AS p99_min,
                    ROUND(
                        AVG(CASE WHEN last_reported_age_seconds > 3600 THEN 100.0 ELSE 0.0 END), 2
                    ) AS gt60_pct,
                    ROUND(
                        AVG(CASE WHEN last_reported_age_seconds > 5400 THEN 100.0 ELSE 0.0 END), 2
                    ) AS gt90_pct,
                    ROUND(
                        AVG(CASE WHEN last_reported_age_seconds > 7200 THEN 100.0 ELSE 0.0 END), 2
                    ) AS gt120_pct,
                    ROUND(
                        AVG(CASE WHEN last_reported_age_seconds > 86400 THEN 100.0 ELSE 0.0 END), 2
                    ) AS gt24h_pct
                FROM marts.fct_station_availability
                WHERE is_installed
                """
            )
        )[0]

    return {
        "generated_at_utc": datetime.now(tz=UTC).isoformat(),
        "Q1_NETWORK_OVERVIEW": {"overall": q1_overall, "by_day": q1_daily},
        "Q2_STATION_EXCLUSIONS": q2_exclusions,
        "Q3_TOP_PRIORITY_STATIONS": q3_top10,
        "Q4_EMPTY_VS_FULL_SPLIT": q4_split,
        "Q5_HOURLY_PATTERNS": {"worst_5": q5_worst, "best_5": q5_best},
        "Q6_WEATHER_ASSOCIATIONS": {
            "by_weather_category": q6_by_category,
            "by_precipitation": q6_by_precip,
        },
        "Q7_COVERAGE_AND_CAPACITY_DIAGNOSTICS": {
            "intervals": q7_intervals,
            "daily_coverage": q7_daily_cov,
            "capacity_invariant": q7_capacity,
        },
        "Q8_LAST_REPORTED_LAG": q8_lag,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate reproducible JSON metrics backing README.md and FINDINGS.md."
    )
    parser.add_argument("--db-path", type=Path, default=Path("data/velib.duckdb"))
    parser.add_argument("--parquet-dir", type=Path, default=Path("data/exports/parquet"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    report = generate_findings_report(db_path=args.db_path, parquet_dir=args.parquet_dir)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
