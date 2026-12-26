# Power BI Dashboard Build Guide (5 Pages)

This folder packages the serving layer for the **Vélib’ Station Reliability** Power BI dashboard. All visuals read directly from the atomic ZSTD Parquet exports produced by:

```powershell
uv run velib-export
```

Exports land in `data/exports/parquet/` alongside `data/exports/export_manifest.json` (which records row counts, coverage, station exclusions, and data attributions).

---

## 1. Connect Power BI Desktop to Exported Parquet

1. Open **Power BI Desktop**.
2. Click **Get Data → Blank Query → Transform Data**.
3. In Power Query Editor, create a Text parameter named `ExportFolderPath` pointing to your local `<repo>\data\exports\parquet` directory.
4. Paste each query from [load_parquet_m_queries.pq](load_parquet_m_queries.pq) to load all 8 tables:
   - `dim_station`
   - `dim_date`
   - `mart_overview_daily`
   - `mart_station_reliability`
   - `mart_hourly_patterns`
   - `mart_weather_holiday_hourly`
   - `mart_data_coverage_daily`
   - `mart_interval_timeline`
5. Click **Close & Apply**.

---

## 2. Star-Schema Relationships

Configure these single-direction (`1:*`) relationships in **Model View**:

- `dim_station[station_id]` → `mart_station_reliability[station_id]` (`1:1`)
- `dim_date[date_paris]` → `mart_overview_daily[date_paris]` (`1:1`)
- `dim_date[date_paris]` → `mart_weather_holiday_hourly[observed_date_paris]` (`1:*`)
- `dim_date[date_paris]` → `mart_data_coverage_daily[slot_date_paris]` (`1:1`)
- `dim_date[date_paris]` → `mart_interval_timeline[slot_date_paris]` (`1:*`)

*(Note: `mart_hourly_patterns` is intentionally pre-aggregated by `(day_type, paris_hour, rush_period)` and uses a `day_type` slicer directly.)*

---

## 3. Add DAX Measures

Create a `_Measures` table (Enter Data → empty table) and paste the weighted measures from [measures.dax](measures.dax).

> Never average precomputed rate columns in visuals — always bind charts and KPI cards to the `DIVIDE(SUM(...), SUM(...))` measures.

---

## 4. Dashboard Pages (5 Pages)

| # | Page Name | Source Table(s) | Recommended Visuals |
|---|---|---|---|
| **1** | **Overview** | `mart_overview_daily`, `dim_date` | KPI cards (`Empty Rate (Total)`, `Empty Rate (Mechanical)`, `Empty Rate (E-Bike)`, `Full Rate`, `Unavailability Rate`, `Interval Coverage %`), daily trend line, `day_type` slicer |
| **2** | **Station Ranking & Map** | `mart_station_reliability` | Azure Map / Map (`lat`, `lon`, bubble size = `capacity`, color = `unavailability_rate`, filtered to `is_eligible_for_ranking = TRUE`), Top-20 Priority table (`priority_rank`, `priority_score`, `empty_rate_total`, `empty_rate_mechanical`, `empty_rate_ebike`, `full_rate`, `operating_coverage_pct`), prominent **Exclusion Disclosure Banner** bound to `[Ranking Exclusion Disclosure Text]` |
| **3** | **Time-of-Day Patterns** | `mart_hourly_patterns` | Dual line/area charts by `paris_hour` (`0–23`, `Europe/Paris`) for `Hourly Empty Rate (Total / Mechanical / E-Bike)` and `Hourly Full Rate`, `rush_period` shading (`07:00–10:00`, `17:00–20:00`), `day_type` slicer (separating holiday vs. normal weekdays) |
| **4** | **Weather & Holidays** | `mart_weather_holiday_hourly`, `dim_date` | Bar chart by `weather_category` and `temp_band` showing `[Weather Empty Rate (Total)]`, `[Weather Full Rate]`, and `[Weather Hours Observed]` tooltip/label; holiday comparison (`day_type`); visible caveat banner bound to `[Association Caveat Note]` |
| **5** | **Data Coverage & Quality** | `mart_data_coverage_daily`, `mart_interval_timeline` | Daily coverage bar chart vs. `80%` target line, 5-minute interval gap timeline (`is_observed` = green/red, missing intervals kept blank/explicit — never forward-filled), `stale_rate_installed` trend, `capacity_mismatch_rate` card (~47%–51% confirming `bikes + docks != capacity`) |

---

## 5. Required Footer Attribution (All Pages)

> Sources: Vélib’ Métropole GBFS (**ODbL**) · Open-Meteo non-commercial API (**CC-BY 4.0**) · French public holidays (`calendrier.api.gouv.fr`) & Paris Zone C school holidays (`data.education.gouv.fr`, **Licence Ouverte**).

---

## 6. Refreshing

Re-run `velib-load`, `velib-extract-context`, `dbt build`, `velib-check`, and `velib-export` (or trigger the Airflow DAG, which now runs all 5 steps end-to-end), then click **Refresh** in Power BI Desktop.
