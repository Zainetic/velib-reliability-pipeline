# Power BI Serving Layer — Data Dictionary

All Power BI tables load from ZSTD-compressed Parquet files exported atomically from DuckDB (`velib-export`) into `data/exports/parquet/`. Every rate mart stores **both** precomputed rates and additive integer numerators/denominators so Power BI DAX always computes exact weighted rates (`DIVIDE(SUM(...), SUM(...))`) rather than averages of averages.

## Serving Rules & Caveats
- **Empty rate:** Share of observed, installed, renting station snapshots with `0` bikes (reported overall, mechanical, and e-bike separately).
- **Full rate:** Share of observed, installed, returning station snapshots with `0` free docks.
- **Unavailability rate:** Share of observed, operating station snapshots that are either empty (`0` bikes while renting) or full (`0` free docks while returning).
- **Exclusions:** Non-installed / non-operating stations and stations below `min_coverage_pct` (default `80%`) are **excluded from rankings** (`priority_rank` / `unavailability_rank` = `NULL`) and disclosed via `exclusion_reason`.
- **Capacity invariant:** Never assume `num_bikes_available + num_docks_available == capacity` (~46–51% of Vélib’ stations violate this in live feeds).
- **Weather caveat:** Weather comparisons show **associations, not causation**. Always display sample size (`n_hours`, `operating_snapshots`).
- **Demand caveat:** Bike count deltas mix rider trips and rebalancing trucks — never present them as demand.

## Exported Tables (`marts.*`)

| Parquet File | Grain | Power BI Page(s) | Key Columns |
|---|---|---|---|
| `dim_station.parquet` | `station_id` | Shared dim / Page 2 | `station_id`, `station_code`, `station_name`, `lat`, `lon`, `capacity`, `has_credit_card_terminal`, `first_seen_utc`, `last_seen_utc`, `info_snapshot_count`, `min_observed_capacity`, `max_observed_capacity`, `has_capacity_changed` |
| `dim_date.parquet` | `date_paris` | Shared dim / Pages 1, 3, 4, 5 | `date_paris`, `year`, `quarter`, `month`, `month_name`, `iso_week`, `day_of_week_iso`, `day_name`, `is_weekend`, `is_weekday`, `utc_offset_hours_noon`, `is_dst_paris`, `is_dst_transition_day`, `is_public_holiday`, `public_holiday_name`, `is_paris_school_holiday`, `school_holiday_name`, `day_type` |
| `mart_overview_daily.parquet` | `date_paris` | Page 1 — Overview | `expected_slots`, `observed_slots`, `missing_slots`, `interval_coverage_pct`, `distinct_stations_observed`, `operating_station_count`, `excluded_non_operating_station_count`, additive snapshot counters, `empty_rate_total`, `empty_rate_mechanical`, `empty_rate_ebike`, `full_rate`, `unavailability_rate`, `stale_rate_installed`, `capacity_mismatch_rate` |
| `mart_station_reliability.parquet` | `station_id` | Page 2 — Station Ranking & Map | `station_id`, `station_name`, `lat`, `lon`, `capacity`, `snapshot_coverage_pct`, `operating_coverage_pct`, `is_eligible_for_ranking`, `exclusion_reason` (`included` / `not_installed_or_operating` / `below_min_coverage`), additive counters, `empty_rate_*`, `full_rate`, `unavailability_rate`, `rush_hour_empty_rate`, `rush_hour_full_rate`, `priority_score` (`unavailability_rate × capacity`), `priority_rank`, `unavailability_rank` |
| `mart_hourly_patterns.parquet` | `(day_type, paris_hour, rush_period)` | Page 3 — Time-of-Day Patterns | `hourly_pattern_key`, `day_type`, `paris_hour` (`0–23`, `Europe/Paris`), `rush_period` (`morning_rush` / `evening_rush` / `off_peak`), `n_distinct_days`, `n_distinct_snapshots`, additive counters, `empty_rate_*`, `full_rate`, `unavailability_rate` |
| `mart_weather_holiday_hourly.parquet` | `observed_hour_utc` | Page 4 — Weather & Holidays | `observed_hour_utc`, `observed_hour_paris`, `observed_date_paris`, `paris_hour`, `day_type`, holiday flags, `temperature_c`, `temp_band`, `precipitation_mm`, `rain_mm`, `is_precipitating`, `wind_speed_kmh`, `wind_band`, `weather_code`, `weather_category`, `n_snapshots_in_hour`, additive counters, `empty_rate_*`, `full_rate`, `unavailability_rate` |
| `mart_data_coverage_daily.parquet` | `slot_date_paris` | Page 5 — Data Coverage & Quality | `expected_slots`, `observed_slots`, `missing_slots`, `interval_coverage_pct`, `meets_min_coverage`, `avg_stations_observed`, `min_stations_observed`, `max_stations_observed`, `installed_snapshots`, `stale_installed_snapshots`, `stale_rate_installed`, `capacity_mismatch_snapshots`, `capacity_checked_snapshots`, `capacity_mismatch_rate`, `operating_station_count`, `non_operating_station_count` |
| `mart_interval_timeline.parquet` | `slot_utc` | Page 5 — Gap Timeline | `slot_utc`, `slot_paris`, `slot_date_paris`, `day_type`, `is_observed`, `observed_snapshot_count`, `feed_last_updated_utc` (`NULL` when missing), `stations_observed` (`0` when missing) |

## Data Attributions (Required on Dashboard Footer)
- **Vélib’ Métropole GBFS** — Open Database License (**ODbL**)
- **Open-Meteo** (non-commercial free tier, `< 10,000` req/day) — **CC-BY 4.0**
- **French public holidays** (`calendrier.api.gouv.fr`) & **Paris (Zone C) school holidays** (`data.education.gouv.fr`) — **Licence Ouverte**
