# Vélib’ Station Reliability Pipeline

[![CI](https://github.com/Zainetic/velib-reliability-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Zainetic/velib-reliability-pipeline/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![DuckDB 2.0](https://img.shields.io/badge/DuckDB-2.0.1-FFF000?logo=duckdb&logoColor=black)
![dbt 1.12](https://img.shields.io/badge/dbt-1.12.8-FF694B?logo=dbt&logoColor=white)
![Airflow 3.4](https://img.shields.io/badge/Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-%3E%3D1.10-844FBA?logo=terraform&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Desktop-F2C811?logo=powerbi&logoColor=black)
![Ruff](https://img.shields.io/badge/Code%20Style-Ruff-D7FF64?logo=ruff&logoColor=black)

An end-to-end, cloud-to-BI data engineering and analytics pipeline built to answer one core question:

> **Where and when do Vélib’ riders find no bike, or no free dock, and which stations should be prioritised?**

Engineered to be **reproducible, idempotent, cost-disciplined, and interview-defensible** — favoring a single-node analytical stack (`Lambda → S3 → Airflow → DuckDB → dbt → Parquet → Power BI`) over unnecessary distributed compute where ~440k rows/day fits cleanly in milliseconds locally.

**Quick Links:** [Findings & 3 Recommendations](FINDINGS.md) · [Architecture Decisions (ADR-001 → ADR-010)](DECISIONS.md) · [Power BI 5-Page Build Guide](powerbi/README.md) · [Data Dictionary](powerbi/DATA_DICTIONARY.md) · [Reproducible Metrics Script](scripts/generate_findings_metrics.py)

---

## Table of Contents

- [1. Executive Summary & Verified Baseline Findings](#1-executive-summary--verified-baseline-findings)
- [2. End-to-End Architecture & Design Philosophy](#2-end-to-end-architecture--design-philosophy)
- [3. Data Sources, S3 Layout & Real-World API Quirks Discovered](#3-data-sources-s3-layout--real-world-api-quirks-discovered)
- [4. Data Warehouse & dbt Modeling Layers](#4-data-warehouse--dbt-modeling-layers)
- [5. Metric Definitions, Exclusions & Analytical Rules](#5-metric-definitions-exclusions--analytical-rules)
- [6. Orchestration (Airflow 3.4.1), Quality Gates, Testing & CI/CD](#6-orchestration-airflow-341-quality-gates-testing--cicd)
- [7. AWS Infrastructure, Cost Breakdown & Security](#7-aws-infrastructure-cost-breakdown--security)
- [8. Complete Setup, Operations & CLI Reference](#8-complete-setup-operations--cli-reference)
- [9. Architecture Decision Records (ADRs)](#9-architecture-decision-records-adrs)
- [10. Repository Structure](#10-repository-structure)
- [11. Limitations, Caveats & Evolution Roadmap](#11-limitations-caveats--evolution-roadmap)
- [12. Data Sources & Licensing](#12-data-sources--licensing)

---

## 1. Executive Summary & Verified Baseline Findings

> **Sample-Scope Disclosure (`Q1`, `Q7`):** The baseline results below cover **26 hours across 2 non-working holiday days** — `2026-12-25 20:55 CET` (`public_holiday`, `37` slots) through `2026-12-26 21:55 CET` (`weekend`, `264` slots). Normal Paris workweeks resume **`2027-01-04`**; re-running the pipeline refreshes every mart and finding automatically as normal weekdays accumulate. Every figure below traces verbatim to [scripts/generate_findings_metrics.py](scripts/generate_findings_metrics.py) (`Q1`–`Q8`).

### Headline Metrics

| Metric | Verified Value | Query / Source |
|---|---:|---|
| 5-minute intervals collected | **`301 / 301` (`100.00%`, `0` gaps)** | `Q7` |
| Station-snapshot rows (`raw` == `fct`) | **`459,326`** (`452,403` operating) | `Q1` / `velib-check` |
| Stations ranked / excluded | **`1,503` ranked** (`100.0%` coverage) / **`23` excluded** (`not_installed_or_operating`) | `Q2` |
| Empty rate (total / **mechanical** / **e-bike**) | **`1.90%` / `14.58%` / `8.47%`** (`7.7×` mechanical gap) | `Q1` |
| Stations `≥ 50%` empty by bike type | **`199` mechanical** (`13.2%`) · **`54` e-bike** | `Q4` |
| Full rate / overall unavailability | **`2.00%` / `3.90%`** (`51.27%` full = `9,036` snaps vs. `48.73%` empty = `8,588` snaps) | `Q1`, `Q4` |
| Capacity invariant mismatch (`bikes + docks != capacity`) | **`44.74%`** (`43.70%` / `200,745` below; `1.04%` / `4,778` above) | `Q7` |
| Installed stale rate (`last_reported > 120m`) | **`0.99%`** (`n = 456,316`; `0.94%` `> 24h`) | `Q8` |
| Automated verification | **`45` pytest** · **`134` dbt checks** (`16` models + `118` tests) · **CI green** | CI / local runs |

### Top 5 Priority Stations Preview (`Q3`)

Stations are ranked by **`priority_score = unavailability_rate × capacity`** to prioritize large, chronically empty or full stations affecting the most riders rather than noisy small stations. **6 of the Top 10** are exclusively full (`full_only`), and **4 of the Top 10** are exclusively empty (`empty_only`).

| Rank | Code | Station | Cap | Empty % (Mech / E-Bike) | Full % | Unavail % | Score | Dominant Issue |
|---:|---|---|---:|---|---:|---:|---:|---|
| 1 | `13019` | Fernand Braudel - Vincent Auriol | 64 | `0.00%` (`0.00%` / `0.00%`) | **`45.51%`** | `45.51%` | `29.13` | `full_only` |
| 2 | `16129` | Ceinture du Lac Inferieure - Saint-Cloud | 42 | **`65.12%`** (`69.44%` / `65.12%`) | `0.00%` | `65.12%` | `27.35` | `empty_only` |
| 3 | `10107` | Gare du Nord - Hôpital Lariboisière | 49 | `0.00%` (`0.00%` / `0.00%`) | **`51.83%`** | `51.83%` | `25.40` | `full_only` |
| 4 | `8025` | Miromesnil - La Boétie | 35 | `0.00%` (`0.00%` / `0.00%`) | **`61.13%`** | `61.13%` | `21.40` | `full_only` |
| 5 | `12105` | Bercy - Villot | 33 | `0.00%` (`0.00%` / `0.00%`) | **`62.46%`** | `62.46%` | `20.61` | `full_only` |

On Saturday (`weekend`, `n = 1` day, `Q5`), unavailability peaked in the late afternoon — **`17:00` (`5.18%`)**, **`16:00` (`4.86%`)**, and **`14:00` (`4.62%`)** — and bottomed out overnight at **`01:00` (`3.24%`)**. See [FINDINGS.md](FINDINGS.md) for the full Top 10 table, weather associations (`Q6`), and **three evidence-backed operational recommendations**.

---

## 2. End-to-End Architecture & Design Philosophy

```mermaid
flowchart LR
    subgraph Sources["External Open Data"]
        GBFS["Velib GBFS API (ODbL)"]
        OM["Open-Meteo Weather (CC-BY 4.0)"]
        HOL["French Public & Zone C Holidays (Licence Ouverte)"]
    end

    subgraph AWS["AWS eu-north-1 (24/7 Collection)"]
        EB["EventBridge Scheduler (5m status / 1h info)"]
        LAM["Lambda Python 3.13 ARM64 (Schema Check + gzip)"]
        S3["Private S3 Bucket (Hive dt=YYYY-MM-DD)"]
        CW["CloudWatch Alarms + SNS Email"]
    end

    subgraph Local["Local Orchestration & Analytics (Docker + uv)"]
        AF["Airflow 3.4.1 (LocalExecutor + Postgres 16)"]
        LD["velib-load (Manifest + Rebuild CLI)"]
        CTX["velib-extract-context (Weather + Holidays)"]
        DB["DuckDB (raw / staging / intermediate / marts)"]
        DBT["dbt-duckdb (16 models, 118 tests)"]
        CHK["velib-check (5 Quality Gates)"]
        EXP["velib-export (Atomic ZSTD Parquet)"]
    end

    subgraph Serve["Serving"]
        PBI["Power BI Desktop (5-Page Dashboard)"]
    end

    EB --> LAM
    GBFS --> LAM
    LAM --> S3
    LAM --> CW
    S3 --> LD
    OM --> CTX
    HOL --> CTX
    AF --> LD
    AF --> CTX
    AF --> DBT
    AF --> CHK
    AF --> EXP
    LD --> DB
    CTX --> DB
    DB --> DBT
    DBT --> CHK
    DBT --> EXP
    EXP --> PBI
```

### Why This Split?

- **24/7 cloud collection, local analytics:** Live Vélib’ snapshots disappear permanently if missed, so collection runs continuously in AWS Lambda + EventBridge Scheduler → S3 even when the laptop is off. Weather (`Open-Meteo`) and French holiday APIs support historical retrieval, so Airflow fetches them locally alongside incremental S3 loading, dbt modeling, quality gating, and Parquet export (`ADR-003`).
- **Why no Spark, Kafka, or Kubernetes?** Expected volume is **~1,526 stations × 288 snapshots/day ≈ 440k rows/day** (~9.5k S3 PUTs/month, ~0.32 GB/month gzipped). Distributed streaming or cloud warehouses would multiply cost and operational complexity with zero analytical benefit at this scale (`ADR-001`). DuckDB processes millions of rows locally in sub-second queries, and atomic ZSTD Parquet exports remove Power BI ODBC driver friction (`ADR-010`).

### Component & Pinned Tech Stack

| Layer | Technology | Pinned Version | Role |
|---|---|---|---|
| Runtime & Packaging | Python + `uv` (`hatchling`) | `>=3.13,<3.14` / `hatchling==1.33.0` | Reproducible CLI package & lockfile (`uv.lock`) |
| Cloud Collector | AWS Lambda (ARM64) + EventBridge Scheduler | Python 3.13 stdlib + runtime `boto3` | Zero-dep 5-min / 1-hr ingestion & strict validation |
| Local AWS SDK & Config | `boto3`, `python-dotenv` | `1.45.8`, `1.2.4` | Incremental S3 sync, SNS alerts, `.env` loading |
| Infrastructure as Code | Terraform (`aws`, `archive`) | `>=1.10.0` (`~> 6.75.0`, `~> 2.8.1`) | Provisions 17 AWS resources in `eu-north-1` |
| Orchestration | Apache Airflow (`LocalExecutor`) + Postgres | `apache/airflow:3.4.1-python3.13` / `postgres:16` | Daily Task SDK DAG, catch-up, backfills, single-writer pool |
| Analytical Warehouse | DuckDB | `2.0.1` | Embedded OLAP engine with native `Europe/Paris` TZ/DST |
| Transformation & Testing | `dbt-core` + `dbt-duckdb` | `1.12.8` / `1.12.0` | 16 models + 118 data tests (isolated `/opt/dbt-venv` in Docker) |
| Quality, Lint & Tests | `pytest`, `ruff` | `9.2.0`, `0.17.8` | 45 tests incl. offline e2e `dbt build` & bad-input injection |
| CI/CD | GitHub Actions | `actions/checkout@v7.0.1`, `astral-sh/setup-uv@v10.4.2` | Lint, format check, pytest, `dbt parse` (`contents: read`) |
| BI Serving | Power BI Desktop + ZSTD Parquet | Local Desktop | 5-page dashboard reading atomic Parquet exports |

---

## 3. Data Sources, S3 Layout & Real-World API Quirks Discovered

### Upstream Sources

| Source | Endpoint / Dataset | Cadence | Historical Backfill? | License |
|---|---|---|---|---|
| **Vélib’ Métropole GBFS** (`station_status`) | Discovered via `gbfs.json` | Every `5 min` (`cron(0/5 * * * ? *)` UTC) | **No** (live only → AWS 24/7) | **ODbL** |
| **Vélib’ Métropole GBFS** (`station_information`) | Discovered via `gbfs.json` | Hourly (`cron(0 * * * ? *)` UTC) | **No** (live only → AWS 24/7) | **ODbL** |
| **Open-Meteo Weather** (Paris `48.8566, 2.3522`) | `api.open-meteo.com/v1/forecast` (`≤ 60d`) / `archive-api.open-meteo.com/v1/archive` (`> 60d`) | Hourly (`UTC`) | Yes (`past_days` / archive) | **CC-BY 4.0** (`< 10,000` req/day) |
| **French Public Holidays** | `calendrier.api.gouv.fr/jours-feries/metropole/{year}.json` | Per run (yearly) | Yes | **Licence Ouverte** |
| **Paris School Holidays (Zone C)** | `data.education.gouv.fr` (`fr-en-calendrier-scolaire`) | Per run (yearly) | Yes | **Licence Ouverte** |

### Raw S3 Lake Layout & Immutability

Every collected GBFS snapshot is stored **byte-for-byte unchanged** inside a private, AES256-encrypted S3 bucket using Hive date partitioning keyed on the feed's UTC `lastUpdatedOther` timestamp (making writes naturally idempotent per `(feed, lastUpdatedOther)`):

```text
s3://<bucket>/raw/{feed}/dt={YYYY-MM-DD}/{feed}_{YYYYMMDDTHHMMSSZ}.json.gz
```

Each S3 object carries `ContentType=application/json`, `ContentEncoding=gzip`, and collector diagnostics in S3 user metadata (`fetched_at_utc`, `feed_last_updated`, `feed_age_seconds`, `station_count`, `raw_bytes`, `gzip_bytes`, `source_url`).

If `fetched_at - lastUpdatedOther > MAX_FEED_AGE_SECONDS` (default `900` s), the Lambda **still archives the raw snapshot to S3 as forensic evidence** and then raises `StaleFeedError`, triggering the existing Lambda `Errors` CloudWatch alarm at zero extra custom-metric cost (`ADR-006`). Missing or malformed fields raise `SchemaValidationError` **before** writing to S3.

### Real-World Data Quirks Discovered (Live Inspection)

Every schema and parsing rule was written only after inspecting live API responses (`ADR-004`, `ADR-007`, `ADR-008`):

1. **Non-standard GBFS timestamp & nested bike counts:** Vélib’ uses `lastUpdatedOther` (not `last_updated`), updating roughly every 60 seconds despite `ttl: 3600`. `station_status` duplicates snake_case and camelCase keys (`num_bikes_available` / `numBikesAvailable`), nests bike counts as `[{"mechanical": x}, {"ebike": y}]`, uses integer `0`/`1` flags, and mixes integer `station_id` with string `stationCode`.
2. **Broken capacity invariant:** In the initial live probe, `773 / 1,526` stations (**`50.7%`**) violated `num_bikes_available + num_docks_available == capacity`. Across the full `459,326`-row baseline (`Q7`), **`44.74%`** mismatch (`43.70%` / `200,745` rows below capacity; `1.04%` / `4,778` rows above). Free docks must **never** be derived by subtracting bikes from capacity.
3. **Hourly sawtooth `last_reported` heartbeat:** Station-level `last_reported` resets roughly once per hour shortly after `:00Z` (`p50 = 32.9m`, `p90 = 57.4m`, `p95 = 60.0m`, `p99 = 68.3m` across `n = 456,316` installed rows, `Q8`). A naive 15-minute threshold falsely flags almost the entire network. The flagged share drops sharply from `4.93%` (`> 60m`) to a flat plateau at **`0.99%` (`> 90m` and `> 120m`)** and `0.94%` (`> 24h`) — empirically justifying `STALE_THRESHOLD_MINUTES=120`.
4. **French school holiday API encoding:** `data.education.gouv.fr` stores Paris local midnight as UTC (`22:00Z` in CEST summer time, `23:00Z` in CET winter time), so timestamps must be converted to `Europe/Paris` **before** extracting calendar dates to prevent 1-day shifts. The loader also excludes `population = "Enseignants"` duplicates and normalizes single-day bridge days where `start_date == end_date` (e.g., `Pont de l'Ascension` `2027-05-07`) to half-open `[start, start + 1d)` intervals (while still rejecting `end < start`).

---

## 4. Data Warehouse & dbt Modeling Layers

DuckDB is organized into four explicit schemas (`raw`, `staging`, `intermediate`, `marts`), enforced via the custom `dbt/macros/generate_schema_name.sql` macro so dbt never prefixes schema names with `main_`.

| Layer | Materialization | Count | Objects | Key Engineering Pattern |
|---|---|---:|---|---|
| **`raw`** | DuckDB tables (`velib-load`, `velib-extract-context`) | 6 | `ingestion_manifest`, `station_status`, `station_information`, `weather_hourly`, `public_holidays`, `school_holidays` | Strict pre-transaction validation (`schemas.py`), manifest tracking per `s3_key`, atomic `DELETE` + vectorized `UNNEST` inserts |
| **`staging`** | dbt views | 5 | `stg_station_status`, `stg_station_information`, `stg_weather_hourly`, `stg_public_holidays`, `stg_school_holidays` | Type normalization, explicit UTC timestamps, renaming, bike-type extraction, deduplication guards |
| **`intermediate`** | dbt views | 2 | `int_expected_intervals`, `int_station_availability_enriched` | Complete 5-min UTC gap spine (nearest-300s rounding) & as-of valid-from/valid-to station metadata join |
| **`marts`** | dbt tables | 9 | `dim_station`, `dim_date`, `fct_station_availability` + 6 analytical serving marts | Star schema, native DuckDB `Europe/Paris` DST logic, additive numerators/denominators for weighted DAX |

### Key Modeling Decisions

- **Nearest-5-minute slot rounding (`int_expected_intervals`):** Vélib’ timestamps arrive with minor upstream jitter (e.g., `:59:52Z` or `:00:02Z`). Floor truncation would shove `:59:52Z` into `:55:00Z` and invent phantom gaps and duplicates. Rounding to the nearest 300 seconds (`to_timestamp(round(epoch / 300.0) * 300)`) aligns snapshots accurately while keeping truly missing 5-minute intervals explicit (`is_observed = FALSE`) — **never forward-filled** (`ADR-007`).
- **As-of station metadata join (`int_station_availability_enriched`):** Joins `stg_station_status` to `stg_station_information` on valid-from/valid-to windows (with version 1 back-bounded so status snapshots arriving seconds before the first hourly info snapshot still match).
- **Exact 1:1 raw-to-fact reconciliation (`fct_station_availability`):** Retains **all** raw status rows so `raw.station_status == marts.fct_station_availability` reconciles exactly, while setting `is_empty_*` and `is_full` to `NULL` for non-installed or non-renting/returning stations so SQL `AVG()` excludes them cleanly from rate denominators.
- **Native `Europe/Paris` DST handling (`dim_date`):** Computes `utc_offset_hours_noon`, `is_dst_paris`, and `is_dst_transition_day` natively in DuckDB 2.0.1 (spring-forward `2027-03-28` verified by singular test `assert_dst_spring_forward_detected.sql`), enriched with official French public holidays and Paris Zone C school holidays (`day_type`).

### Analytical Serving Marts (Exported to ZSTD Parquet)

All 8 serving tables below are exported atomically via `velib-export` (`.tmp` write → read-back row-count check → atomic rename) into `data/exports/parquet/` alongside `export_manifest.json`. Every rate mart ships **both** precomputed rates and additive integer numerators/denominators so Power BI DAX always uses `DIVIDE(SUM(...), SUM(...))`.

| Table / Parquet File | Grain | Primary Dashboard Usage |
|---|---|---|
| `dim_station.parquet` | `station_id` | Shared station dimension & capacity-change tracking |
| `dim_date.parquet` | `date_paris` | Shared calendar, DST & `day_type` dimension |
| `mart_overview_daily.parquet` | `date_paris` | Page 1 — Daily KPIs, trends & exclusions |
| `mart_station_reliability.parquet` | `station_id` | Page 2 — Ranked stations, priority score & map |
| `mart_hourly_patterns.parquet` | `(day_type, paris_hour, rush_period)` | Page 3 — Hourly & rush-hour profiles |
| `mart_weather_holiday_hourly.parquet` | `observed_hour_utc` | Page 4 — Weather & holiday associations with sample sizes |
| `mart_data_coverage_daily.parquet` | `slot_date_paris` | Page 5 — Coverage %, staleness & capacity mismatch |
| `mart_interval_timeline.parquet` | `slot_utc` | Page 5 — Explicit 5-min gap timeline |

---

## 5. Metric Definitions, Exclusions & Analytical Rules

| Metric | Definition / Formula | Default / Threshold |
|---|---|---|
| **Empty rate (total)** | `COUNT(num_bikes_available = 0) / COUNT(*)` over observed, **installed & renting** snapshots | — |
| **Empty rate (mechanical / e-bike)** | Same denominator, evaluated separately on `num_mechanical_bikes = 0` and `num_ebikes = 0` | — |
| **Full rate** | `COUNT(num_docks_available = 0) / COUNT(*)` over observed, **installed & returning** snapshots | — |
| **Unavailability rate** | Share of observed, **operating** snapshots that are empty while renting OR full while returning | — |
| **Interval coverage %** | `observed_5min_slots / expected_5min_slots` from `int_expected_intervals` | `MIN_COVERAGE_PCT=0.80` |
| **Priority score & ranking** | `unavailability_rate × capacity`; ranked only when `is_eligible_for_ranking = TRUE` | Disclosed via `exclusion_reason` |
| **Exclusion reasons** | `included` · `not_installed_or_operating` · `below_min_coverage` (`priority_rank = NULL` when excluded) | Enforced by dbt test |
| **Stale station flag** | `feed_last_updated_utc - last_reported_utc > STALE_THRESHOLD_MINUTES` (installed stations) | `STALE_THRESHOLD_MINUTES=120` |
| **Rush hours (`Europe/Paris`)** | Weekdays (`day_type = 'normal_weekday'` or weekday slice) in morning/evening windows | `07:00–10:00`, `17:00–20:00` |

**Methodological guardrails enforced across SQL, DAX, and docs:**
- Missing intervals are recorded explicitly and **never forward-filled**.
- Stations that are not installed or not operating — or below `MIN_COVERAGE_PCT` — are excluded from rankings with exclusions disclosed prominently in both reports and Power BI.
- Public holidays and Paris (Zone C) school holidays are flagged and analyzed separately from normal weekdays.
- Weather metrics represent **observational associations, not causation**, and always state sample sizes (`n_hours`, `operating_snapshots`).
- Snapshot bike-count deltas mix rider trips and rebalancing trucks and are **never** presented as rider demand.

---

## 6. Orchestration (Airflow 3.4.1), Quality Gates, Testing & CI/CD

### Airflow 3.4.1 Daily DAG (`velib_reliability_pipeline`)

Runs locally in Docker Compose using `LocalExecutor` + `postgres:16` (no Redis, Celery, or Flower) via Airflow 3's `airflow.sdk` Task SDK (`@dag`, `@task`, `get_current_context`):

```text
sync_and_load_velib  →  extract_weather_and_holidays  →  dbt_build  →  verify_reconciliation  →  export_marts
```

- **Schedule & catch-up:** `@daily` in UTC (`start_date = 2026-12-25 UTC`, `catchup = True`), mapping each DAG run 1:1 to S3 `dt=YYYY-MM-DD` partitions so missed days recover cleanly after laptop downtime.
- **Retries:** `retries = 2`, `retry_delay = 2m`, exponential backoff.
- **DuckDB concurrency safety:** `max_active_runs = 1` and a 1-slot Airflow pool (`duckdb_single_writer`, created by `airflow-init`) prevent DuckDB write-lock collisions during catch-up and backfills.
- **Isolated dbt environment (`/opt/dbt-venv`):** `airflow/Dockerfile` installs `duckdb==2.0.1`, `python-dotenv==1.2.4`, and `velib-pipeline --no-deps` into Airflow's Python (preserving Airflow's bundled `boto3`/`botocore` for `aiobotocore`), while isolating `dbt-core==1.12.8` and `dbt-duckdb==1.12.0` in `/opt/dbt-venv` to avoid `pydantic`/`click` conflicts (`ADR-008`).
- **Live-verified idempotency:** Catch-up (`scheduled__2026-12-25`), manual current day (`manual__2026-12-26`), `docker compose down`/`up`, and `airflow backfill create --reprocess-behavior completed` produced identical warehouse state (`437,962` rows, `0` duplicates, `287/287` intervals at the time of the Phase 3 check).

### Two-Layer Observability

1. **AWS CloudWatch Alarms → SNS Email (24/7 collection monitoring):**
   - `velib-reliability-collector-errors`: `AWS/Lambda Errors >= 1` (5-min period, `treat_missing_data = "notBreaching"`) — catches HTTP failures, schema drift, and stale feeds (`StaleFeedError`).
   - `velib-reliability-collector-stopped`: `AWS/Lambda Invocations < 1` (15-min period, `treat_missing_data = "breaching"`) — detects silent scheduler stoppage instead of sitting in `INSUFFICIENT_DATA`.
   - Verified end-to-end via controlled failure drill (`{"feeds": ["controlled_alert_drill"]}` → `ALARM` → SNS email confirmed).
2. **Warehouse Quality Gates (`velib-check` / `verify_reconciliation` task):**
   Enforces 5 automated checks after every `dbt build` and optionally publishes a structured JSON failure report to SNS if `ALERT_SNS_TOPIC_ARN` is set:

   | Gate Name | Condition | Notes |
   |---|---|---|
   | `raw_to_fact_reconciliation` | Manifest sums == `raw.*` == `fct_station_availability` & `0` duplicate keys | Fails loudly on any drop or duplication |
   | `data_freshness` | `MAX(feed_last_updated_utc)` within `MAX_FRESHNESS_MINUTES` (`180`) | Auto-skipped in Airflow for historical backfills (`target_day < today_utc`) |
   | `interval_coverage` | `observed / expected >= MIN_COVERAGE_PCT` (`0.80`) | Logs up to 10 sample missing UTC slots |
   | `stale_station_rate` | Installed stale % `<= MAX_STALE_STATION_PCT` (`0.15`) | Guards against silent upstream freeze |
   | `station_count_sanity` | `dim_station` and latest snapshot count `>= MIN_STATION_COUNT` (`1000`) | Catches truncated upstream feeds |

### Automated Testing & GitHub Actions CI

- **`45` pytest tests across 7 modules:**
  - `test_collector.py` — Lambda discovery, validation, staleness & S3 write logic
  - `test_loader.py` — Manifest tracking, schema drift, incremental load & `--rebuild`
  - `test_context.py` — Open-Meteo endpoint selection, school holiday UTC-midnight/bridge-day parsing
  - `test_dag_structure.py` — DAG topology, pool, retries, and `max_active_runs=1`
  - `test_checks_and_failures.py` — Offline synthetic end-to-end `dbt build` (isolated `--target-path`/`--log-path`) plus deliberately injected bad inputs (gaps, stale feeds/stations, duplicate keys, station drops, renamed fields, negative counts, bike-type mismatches, corrupt gzip)
  - `test_export_marts.py` — Atomic ZSTD Parquet export, read-back verification, manifest attributions
  - `test_findings.py` — Reproducible findings query runner contract
- **`118` dbt data tests (`110` generic + `8` singular invariant tests):**
  - `assert_bike_types_sum_to_total.sql`
  - `assert_christmas_and_new_year_holidays.sql`
  - `assert_dst_spring_forward_detected.sql`
  - `assert_excluded_stations_unranked.sql`
  - `assert_grain_unique_station_timestamp.sql`
  - `assert_non_negative_counts.sql`
  - `assert_rates_within_unit_interval.sql`
  - `assert_raw_to_fact_row_reconciliation.sql`
- **GitHub Actions (`.github/workflows/ci.yml`):** Triggers on pushes to `main` / `feat/**` and PRs to `main` with minimal `contents: read` permissions: `uv sync --frozen` → `ruff check .` → `ruff format --check .` → `pytest -v` → `dbt parse` (`DUCKDB_PATH=":memory:"`).

---

## 7. AWS Infrastructure, Cost Breakdown & Security

Terraform (`infra/`) manages **17 AWS resources** in **`eu-north-1` (Stockholm)** — chosen because the AWS Free Plan account is locked to `eu-north-1`, keeping data in the EU at equal or lower cost than `eu-west-3` (`ADR-005`).

### Provisioned Resources (17 Total)

- **Storage (5):** Private S3 bucket (`force_destroy = false`), `PublicAccessBlock` (all 4 true), `BucketOwnerEnforced`, `AES256` SSE, 7-day incomplete-multipart-upload lifecycle rule.
- **Compute & Logs (2):** ARM64 Python 3.13 Lambda (`velib-reliability-collector`, `128 MB`, `30s` timeout), CloudWatch Log Group (`14`-day retention).
- **IAM (4):** `velib-reliability-lambda-role` + inline policy, `velib-reliability-scheduler-role` + inline policy.
- **Scheduling (2):** `velib-reliability-status-5m` (`cron(0/5 * * * ? *)` UTC, `flexible_time_window = OFF`, max 2 retries) and `velib-reliability-info-1h` (`cron(0 * * * ? *)` UTC).
- **Alerting (4):** SNS topic (`velib-reliability-alerts`), email subscription, and 2 standard CloudWatch Alarms (`collector_errors`, `collector_stopped`).

### Estimated Monthly Cost (`eu-north-1`)

| Service | Usage Driver | Estimated Monthly Cost (w/o Free Tier) |
|---|---|---|
| EventBridge Scheduler | ~9.5k invocations/mo (permanent 14M/mo free tier) | `$0.00` |
| AWS Lambda (ARM64, 128 MB) | ~8,640 status + ~720 info invocations/mo | `~$0.01–0.02` |
| Amazon S3 Standard | ~9.5k PUTs/mo + ~0.32 GB/mo gzipped | `~$0.05–0.06` |
| CloudWatch Logs (14d) + 2 Standard Alarms + SNS Email | Bounded retention, zero custom metrics | `~$0.00` (within standard allowances) |
| **Total Expected / Worst-Case** | **Steady-state estimate** | **`~$0.06–0.08/mo` (`< $0.30/mo` worst-case)** |

### Security & Cost Controls

- **Budget alert first:** Configure an AWS Budget alert (`velib-monthly-budget`, `2.00 USD/month`) before provisioning any resource.
- **Three least-privilege IAM boundaries:**
  1. `velib-deployer` (local CLI/Terraform user): customer managed policy scoped to `eu-north-1` and `velib-reliability-*` resources (note: AWS requires `"Resource": "*"` with a region condition strictly for `logs:DescribeLogGroups`).
  2. `velib-reliability-lambda-role`: allowed only `s3:PutObject` on `<bucket>/raw/*` and `logs:CreateLogStream` / `logs:PutLogEvents` on its own log group.
  3. `velib-reliability-scheduler-role`: allowed only `lambda:InvokeFunction` on the collector Lambda ARN.
- **No secrets in Git:** `.env`, `infra/terraform.tfvars`, `*.tfstate*`, `.venv`, `data/`, `dbt/target/`, `dbt/logs/`, `dbt/.user.yml`, `airflow/logs/`, and `docs/` are all gitignored. Use `infra/teardown.ps1` to empty the S3 bucket and destroy all AWS resources cleanly.

---

## 8. Complete Setup, Operations & CLI Reference

### Prerequisites

- **Python 3.13** + [`uv`](https://docs.astral.sh/uv/)
- **AWS CLI v2** (configured with a least-privilege profile, default `velib`)
- **Terraform `>= 1.10.0`** (only needed to deploy/destroy AWS collector)
- **Docker Desktop** (for local Airflow 3.4.1 + Postgres 16)
- **Power BI Desktop** (Windows, for opening/assembling the 5-page `.pbix` report)

### Configuration Reference (`.env`)

Copy `.env.example` to `.env` and populate your bucket name. All values below are non-secret configuration defaults from [.env.example](.env.example):

| Variable | Default | Purpose |
|---|---|---|
| `AWS_PROFILE` | `velib` | AWS CLI profile used by `velib-load` and SNS alerting |
| `AWS_REGION` | `eu-north-1` | Target AWS region |
| `VELIB_S3_BUCKET` | `velib-reliability-raw-<your-unique-suffix>` | Raw S3 bucket name |
| `ALERT_EMAIL` | `you@example.com` | Email address for Terraform SNS subscription |
| `RAW_LOCAL_DIR` | `data/raw` | Local raw `.json.gz` cache directory |
| `DUCKDB_PATH` | `data/velib.duckdb` | Local DuckDB warehouse path |
| `EXPORT_DIR` | `data/exports` | Root output directory for Parquet + `export_manifest.json` |
| `AWS_CONFIG_DIR` | `~/.aws` | Mounted read-only into Airflow containers |
| `AIRFLOW_UID` | `50000` | UID owning Airflow logs inside Docker |
| `AIRFLOW__API_AUTH__JWT_SECRET` | `change_me_for_local_airflow_dev` | Local dev JWT secret for Airflow 3 API server |
| `STALE_THRESHOLD_MINUTES` | `120` | `last_reported` lag threshold flagging stale stations |
| `MIN_COVERAGE_PCT` | `0.80` | Minimum interval & station coverage for ranking / checks |
| `MAX_FRESHNESS_MINUTES` | `180` | Max allowed snapshot age for `data_freshness` check |
| `MAX_STALE_STATION_PCT` | `0.15` | Max allowed installed stale rate for `stale_station_rate` |
| `MIN_STATION_COUNT` | `1000` | Floor for `station_count_sanity` check |
| `ALERT_SNS_TOPIC_ARN` | *(empty)* | Optional SNS topic ARN for `velib-check` failure alerts |
| `RUSH_MORNING_START` / `END` | `07:00` / `10:00` | Morning rush hour window (`Europe/Paris`, weekdays) |
| `RUSH_EVENING_START` / `END` | `17:00` / `20:00` | Evening rush hour window (`Europe/Paris`, weekdays) |

### Step 1 — Local Environment Setup

```powershell
uv sync
Copy-Item .env.example .env
# Edit .env with your VELIB_S3_BUCKET (and optional ALERT_SNS_TOPIC_ARN)
```

### Step 2 — Deploy or Tear Down the AWS Collector (Terraform)

```powershell
Copy-Item infra/terraform.tfvars.example infra/terraform.tfvars
# Edit infra/terraform.tfvars (bucket_name, alert_email, aws_profile, aws_region)

terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply

# Confirm the SNS subscription email sent by AWS before relying on alerts.
# To safely empty the S3 bucket and destroy all 17 AWS resources:
./infra/teardown.ps1
```

### Step 3 — CLI Reference & Manual Pipeline Runbook

```powershell
# 1. Incremental S3 sync + validated DuckDB load (skips already-loaded objects)
uv run velib-load --sync
# Optional filters: --date-from YYYY-MM-DD --date-to YYYY-MM-DD --raw-dir --db-path --bucket --profile --region

# Full documented rebuild from cached raw gzipped files (idempotent)
uv run velib-load --no-sync --rebuild

# 2. Fetch Open-Meteo hourly Paris weather + French public & Zone C school holidays
uv run velib-extract-context --date-from 2026-12-25 --date-to 2026-12-26
# Optional flags: --years 2026 2027 --skip-weather --skip-holidays --raw-dir --db-path

# 3. Transform & test all 16 dbt models + 118 data tests (134 checks total)
uv run dbt build --project-dir dbt --profiles-dir dbt

# 4. Run 5 warehouse quality gates (add --skip-freshness for historical rebuilds)
uv run velib-check
# Optional flags: --min-coverage-pct --max-freshness-minutes --max-stale-station-pct --min-station-count --sns-topic-arn

# 5. Export 8 ZSTD Parquet serving marts + export_manifest.json
uv run velib-export
# Optional flags: --db-path --export-dir

# 6. Reproduce every Q1–Q8 metric cited in FINDINGS.md and README.md
uv run python scripts/generate_findings_metrics.py
```

### Step 4 — Local Airflow 3.4.1 Orchestration (Docker Compose)

```powershell
# Build & start Postgres 16, airflow-init, api-server, dag-processor, and scheduler
docker compose --env-file .env -f airflow/docker-compose.yml up -d --wait

# Open Airflow UI: http://localhost:8080 (local dev login: airflow / airflow)

# Backfill a date range idempotently (Airflow 3 CLI)
docker compose --env-file .env -f airflow/docker-compose.yml exec -T airflow-scheduler `
  airflow backfill create --dag-id velib_reliability_pipeline `
  --from-date 2026-12-25T00:00:00Z --to-date 2026-12-25T23:59:59Z `
  --reprocess-behavior completed

# Inspect DAG runs
docker compose --env-file .env -f airflow/docker-compose.yml exec -T airflow-scheduler `
  airflow dags list-runs -d velib_reliability_pipeline

# Stop cleanly (Postgres metadata & run history persist in named volume)
docker compose --env-file .env -f airflow/docker-compose.yml down
```

### Step 5 — Power BI 5-Page Dashboard

Follow [powerbi/README.md](powerbi/README.md) to point the Power Query parameter `ExportFolderPath` at `data/exports/parquet/`, paste [powerbi/load_parquet_m_queries.pq](powerbi/load_parquet_m_queries.pq), and add the weighted measures from [powerbi/measures.dax](powerbi/measures.dax).

| # | Page | Source Table(s) | Focus |
|---:|---|---|---|
| **1** | **Overview** | `mart_overview_daily`, `dim_date` | Weighted KPI cards, daily reliability trend, `day_type` slicer |
| **2** | **Station Ranking & Map** | `mart_station_reliability` | Station map, Top-20 priority table, dynamic exclusion banner |
| **3** | **Time-of-Day Patterns** | `mart_hourly_patterns` | Hourly empty (total/mech/e-bike) & full curves, rush-hour shading |
| **4** | **Weather & Holidays** | `mart_weather_holiday_hourly`, `dim_date` | Weather & `day_type` associations with sample sizes + caveat banner |
| **5** | **Data Coverage & Quality** | `mart_data_coverage_daily`, `mart_interval_timeline` | Coverage vs. `80%` target, explicit 5-min gap timeline, staleness & capacity mismatch |

### Step 6 — Local Quality & CI Parity Checks

```powershell
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
uv run dbt test --project-dir dbt --profiles-dir dbt
$env:DUCKDB_PATH = ":memory:"; uv run dbt parse --project-dir dbt --profiles-dir dbt
```

---

## 9. Architecture Decision Records (ADRs)

Full context, alternatives considered, and trade-offs live in [DECISIONS.md](DECISIONS.md):

| ADR | Summary Decision |
|---|---|
| **ADR-001** | Proportionate stack (`Lambda → S3 → Airflow LocalExecutor → DuckDB → dbt → Parquet → Power BI`); no Spark/Kafka/K8s |
| **ADR-002** | Terraform + AWS CLI v2 for readable, reproducible IaC and clean teardown |
| **ADR-003** | Lambda collects Vélib’ GBFS only; Open-Meteo & French holidays fetched in Airflow |
| **ADR-004** | Empirical API inspection findings (`lastUpdatedOther`, `50.7%` capacity mismatch, hourly `last_reported` sawtooth) |
| **ADR-005** | Deploy in `eu-north-1` (Stockholm) per AWS Free Plan region lock |
| **ADR-006** | Hive S3 layout, unchanged gzipped raw payloads, archive-then-raise `StaleFeedError`, `treat_missing_data = "breaching"` |
| **ADR-007** | Local S3 cache + manifest loader, nearest-300s slot rounding, as-of info join, DuckDB 2.0.1 native Paris TZ/DST |
| **ADR-008** | Airflow 3.4.1 `LocalExecutor`, isolated `/opt/dbt-venv`, 1-slot `duckdb_single_writer` pool, holiday API fixes |
| **ADR-009** | 5 `velib-check` quality gates, opt-in SNS alerts, offline e2e `dbt build` bad-input tests, pinned GitHub Actions CI |
| **ADR-010** | 6 analytical marts with additive counters for weighted DAX, capacity-weighted `priority_score`, atomic ZSTD Parquet |

---

## 10. Repository Structure

```text
velib/
├── .github/workflows/ci.yml              # GitHub Actions CI: Ruff, pytest (+ e2e dbt), dbt parse
├── airflow/
│   ├── Dockerfile                        # Airflow 3.4.1 + isolated /opt/dbt-venv (preserves boto3)
│   ├── docker-compose.yml                # LocalExecutor + postgres:16 + duckdb_single_writer pool
│   └── dags/velib_pipeline_dag.py        # 5-task Task SDK DAG (catchup=True, max_active_runs=1)
├── collector/
│   ├── __init__.py
│   └── handler.py                        # Zero-dep Lambda collector (stdlib + runtime boto3)
├── dbt/
│   ├── dbt_project.yml & profiles.yml    # DuckDB project config & configurable vars
│   ├── macros/generate_schema_name.sql   # Clean schema names (raw/staging/intermediate/marts)
│   ├── models/
│   │   ├── staging/                      # 5 staging views + _sources.yml / _staging.yml
│   │   ├── intermediate/                 # 2 intermediate views (gap spine + enriched join)
│   │   └── marts/                        # dim_station, dim_date, fct + 6 analytical marts
│   └── tests/                            # 8 singular invariant & reconciliation tests
├── infra/
│   ├── versions.tf, variables.tf, main.tf, outputs.tf
│   ├── .terraform.lock.hcl
│   ├── terraform.tfvars.example
│   └── teardown.ps1                      # Safe S3 empty + terraform destroy helper
├── powerbi/
│   ├── README.md                         # 5-page dashboard build & refresh guide
│   ├── DATA_DICTIONARY.md                # Grain, columns & caveats for all 8 exported tables
│   ├── load_parquet_m_queries.pq         # Power Query M scripts (single ExportFolderPath param)
│   └── measures.dax                      # Weighted DIVIDE(SUM, SUM) DAX & disclosure banners
├── scripts/
│   └── generate_findings_metrics.py      # Reproducible Q1–Q8 SQL runner backing FINDINGS.md
├── src/velib_pipeline/
│   ├── config.py, schemas.py             # Env settings & strict pre-load schema validators
│   ├── load_duckdb.py                    # velib-load CLI (incremental S3 sync + --rebuild)
│   ├── extract_context.py                # velib-extract-context CLI (Open-Meteo + holidays)
│   ├── checks.py                         # velib-check CLI (5 quality gates + SNS alerts)
│   └── export_marts.py                   # velib-export CLI (atomic ZSTD Parquet + manifest)
├── tests/
│   ├── test_collector.py                 # Lambda discovery, validation & staleness tests
│   ├── test_loader.py                    # Manifest, drift, incremental & rebuild tests
│   ├── test_context.py                   # Weather & holiday API parsing tests
│   ├── test_dag_structure.py             # Airflow DAG topology & pool tests
│   ├── test_checks_and_failures.py       # Offline e2e dbt build + bad-input injection tests
│   ├── test_export_marts.py              # Parquet export & manifest verification tests
│   └── test_findings.py                  # Q1–Q8 findings runner contract test
├── DECISIONS.md                          # Architecture Decision Records (ADR-001 to ADR-010)
├── FINDINGS.md                           # One-page findings summary + 3 recommendations
├── pyproject.toml & uv.lock              # Pinned Python 3.13 environment & CLI entrypoints
└── .env.example                          # Non-secret configuration template
```

---

## 11. Limitations, Caveats & Evolution Roadmap

### Current Limitations
- **Holiday-window baseline:** The initial `Q1`–`Q8` findings span `2026-12-25`–`2026-12-26` (public holiday + weekend). Normal Paris weekdays beginning `2027-01-04` are required before drawing commuter rush-hour conclusions.
- **Capacity mismatch:** `44.74%` of observed rows violate `num_bikes_available + num_docks_available == capacity`.
- **Rebalancing vs. demand:** Bike-count deltas mix rider trips and operator rebalancing trucks — never interpret them as pure rider demand.
- **Observational weather data:** Weather comparisons cover `26` holiday hours (`is_precipitating = false` across all overlapping hours) and reflect associations, not causation.
- **Local orchestration & `.pbix` assembly:** Airflow runs locally when the host machine is powered on (`catchup=True` backfills missed S3 partitions automatically). Power BI scripts, DAX, and data dictionary are complete and ready for interactive `.pbix` visual assembly in Power BI Desktop.

### What Changes at 10× / 100× Scale?
The core architecture separates **immutable cloud raw capture**, **declarative SQL models**, and **serving marts**, so scaling up replaces execution engines rather than rewriting business logic:
- **Storage & warehouse:** Swap local DuckDB for MotherDuck, Snowflake, or BigQuery reading directly from the same Hive-partitioned S3 raw lake; dbt staging/intermediate/marts SQL remains largely intact.
- **Orchestration:** Move the Airflow DAG to managed orchestration (or a lightweight scheduled container job on ECS/Cloud Run) while keeping `velib-check` gates and atomic exports unchanged.
- **BI Serving:** Switch Power BI from local ZSTD Parquet files to scheduled DirectQuery/Import against the cloud warehouse or cloud-hosted Parquet.

---

## 12. Data Sources & Licensing

- **Vélib’ Métropole GBFS** (`station_information`, `station_status`) — Open Database License (**ODbL**)
- **Open-Meteo** (non-commercial free tier, `< 10,000` req/day) — **CC-BY 4.0**
- **French public holidays** (`calendrier.api.gouv.fr`) & **Paris (Zone C) school holidays** (`data.education.gouv.fr`) — **Licence Ouverte**
