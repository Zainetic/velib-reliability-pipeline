# Decisions Log (ADRs)

Architecture and modeling choices, alternatives considered, and trade-offs.

---

## ADR-001: Architecture Stack & Proportionate Scope
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:** Use EventBridge Scheduler → AWS Lambda (ARM64 Python 3.13) → S3 (`eu-north-1`) → local Apache Airflow (`LocalExecutor` + Postgres in Docker Compose) → DuckDB → dbt → exported Parquet marts → Power BI.
- **Alternatives considered:** Spark, Kafka, Kubernetes, cloud warehouse (Snowflake/BigQuery), managed Airflow (MWAA).
- **Rationale:** Expected volume is ~1,526 stations × 288 snapshots/day ≈ 440k rows/day (~9.5k S3 PUTs/month, ~0.32 GB/month gzipped). Distributed streaming/compute adds cost and operational overhead with zero analytical benefit. DuckDB handles millions of rows locally in sub-second queries; exporting marts to Parquet avoids Power BI ODBC driver friction. EventBridge Scheduler is used over legacy EventBridge Rules for its permanent 14M/month free tier and cleaner IAM.
- **Trade-off:** Local Airflow only runs when the laptop is on, so cloud collection must remain decoupled in Lambda/S3 and Airflow must catch up cleanly without duplicating data.

## ADR-002: IaC Tooling — Terraform + AWS CLI
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:** Provision AWS resources using Terraform (`hashicorp/aws` `~> 6.75.0`) and manage CLI/local verification via AWS CLI v2.
- **Alternatives considered:** CloudFormation, AWS SAM.
- **Rationale:** Small, readable HCL (~120 lines), cloud-agnostic tooling that is widely requested in data engineering roles, and reliable teardown via `terraform destroy`.
- **Trade-off:** Requires installing one additional CLI tool (`terraform`) and managing a local state file (gitignored; fine for a single-developer portfolio project).

## ADR-003: Collector Boundary (Vélib’ Only in Lambda)
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:** The 5-minute AWS Lambda collects strictly Vélib’ GBFS feeds: `station_status` every 5 minutes and `station_information` hourly. Open-Meteo hourly weather and French public/school holiday calendars are fetched in Airflow.
- **Alternatives considered:** Fetching weather and holidays inside the same Lambda or a second Lambda.
- **Rationale:** Weather (hourly/historical via `past_days`) and holiday calendars change rarely and can be backfilled at any time — unlike live Vélib’ snapshots which are lost forever if missed. Keeping the Lambda focused isolates collection reliability from third-party weather API hiccups and keeps AWS costs/code minimal.
- **Trade-off:** Weather/holiday enrichment is deferred until Airflow runs locally (Phase 3), which is acceptable because those endpoints support historical retrieval.

## ADR-004: Live Feed Inspection Findings
- **Date:** 2026-12-24 (recorded 2026-12-25)
- **Status:** Accepted (informs Phase 1 & Phase 2 schemas)
- **Empirical findings from live endpoints:**
  1. **Vélib’ GBFS (`gbfs.json`, `station_information.json`, `station_status.json`):**
     - Top-level timestamp field is `lastUpdatedOther` (integer epoch seconds), **not** the standard GBFS `last_updated`. Observed updating roughly every 60s (`1798155621` → `1798155682`) despite `ttl: 3600`.
     - 1,526 stations in both `station_information` (284,952 B raw / 64,742 B gzip) and `station_status` (466,628 B raw / 31,476 B gzip); 0 station ID mismatches between the two feeds.
     - `station_status` duplicates snake_case and camelCase (`num_bikes_available`/`numBikesAvailable`, `num_docks_available`/`numDocksAvailable`; 0 discrepancies observed in sample).
     - Bike types are nested as a list of single-key dicts: `[{"mechanical": x}, {"ebike": y}]` (0 sum mismatches vs `num_bikes_available` in sample).
     - Flags `is_installed`, `is_renting`, `is_returning` are integers (`0`/`1`). Observed: 10 not installed, 23 not renting, 23 not returning.
     - `station_id` is an integer while `stationCode` is a string.
     - **Capacity mismatch confirmed:** 773 of 1,526 stations (**50.7%**) had `num_bikes_available + num_docks_available != capacity` (758 less than capacity, 15 greater than capacity). Never assume bikes + docks == capacity.
     - **Staleness distribution at 2026-12-24T23:41:22Z:** `last_reported` age was `min=2546s (~42 min)`, `p50=2680s (~45 min)`, `p95=3077s (~51 min)`, `max=184,221,124s (~5.8 yr)`; 30 stations >1h, 24 stations >24h. A naive 15-minute threshold would falsely flag 100% of stations. `STALE_THRESHOLD_MINUTES` is provisionally set to `120` pending multi-hour Phase 1 observation.
     - **Phase 1 ~2.5-hour audit (2026-12-25, 31 `station_status` files, 47,306 rows, 46,996 installed rows):** `last_reported` follows an **hourly sawtooth heartbeat** resetting shortly after `:00Z` (`p50` drops from `~60.5–60.9 min` at `:00Z` to `~5.5–6.0 min` at `:05Z`, climbing +5 min per snapshot). For installed stations (`is_installed == 1`): `min=3.5m`, `p10=9.2m`, `p25=16.9m`, `p50=30.4m`, `p75=49.6m`, `p90=59.3m`, `p95=61.6m`, `p99=861.9m`, `max=3,071,716.0m`; share above threshold drops sharply from `8.03%` (`>60m`) to `1.12%` (`>90m`), `1.11%` (`>120m`), and `0.99%` (`>24h`). 1,499/1,526 stations (98.2%) updated `last_reported` at least once; 27 never changed. `bikes + docks != capacity` averaged `46.9%` (`min=46.5%`, `max=47.5%`). Keeping `STALE_THRESHOLD_MINUTES=120` configurable and will re-verify after a full daytime cycle.
     - **License:** ODbL (attribution required in README and Power BI).
  2. **Open-Meteo (`api.open-meteo.com/v1/forecast`):**
     - Requested `temperature_2m`, `precipitation`, `rain`, `wind_speed_10m`, `weather_code` for Paris (`48.8566, 2.3522`) with `timezone=UTC`. Returns ISO 8601 hourly arrays with explicit `hourly_units`.
     - **License & limits:** Non-commercial free tier under **CC-BY 4.0** (attribution required), `< 10,000` calls/day, `< 5,000`/hour, `600`/min.
  3. **French Public Holidays (`calendrier.api.gouv.fr/jours-feries/metropole/{year}.json`):**
     - Returns a JSON object mapping `YYYY-MM-DD` → holiday name (11 entries for 2026). **License:** Licence Ouverte.
  4. **Paris School Holidays (`data.education.gouv.fr`, dataset `fr-en-calendrier-scolaire`, `zones="Zone C"` and `location="Paris"`):**
     - `start_date` and `end_date` are UTC timestamps representing **Paris local midnight** (e.g., `2017-10-20T22:00:00+00:00` in CEST summer time, `2017-11-05T23:00:00+00:00` in CET winter time). **Must convert to `Europe/Paris` before extracting calendar dates**, otherwise dates shift by 1 day.
     - **License:** Licence Ouverte.

## ADR-005: AWS Region — `eu-north-1` (Stockholm)
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:** Deploy all Phase 1 AWS resources in `eu-north-1` (Europe / Stockholm) instead of `eu-west-3` (Europe / Paris).
- **Alternatives considered:** Upgrading off the AWS Free Plan to unlock `eu-west-3`.
- **Rationale:** The new AWS Free Plan account is locked to `eu-north-1` (changing regions requires upgrading off the Free Plan). Lambda/S3 pricing in `eu-north-1` is equal to or slightly lower than `eu-west-3`, well within the approved ~\$0.06–\$0.08/month estimate, and keeps data inside the EU.
- **Trade-off:** Slightly higher network latency from Paris (~30–40 ms) than `eu-west-3`, which is completely negligible for a 5-minute batch HTTP fetch.

## ADR-006: Collector Schedule, S3 Layout, Raw Immutability & Stale-Feed Alerting
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:**
  - Two aligned EventBridge Scheduler crons targeting one ARM64 Python 3.13 Lambda (`velib-reliability-collector`): `cron(0/5 * * * ? *)` for `station_status` and `cron(0 * * * ? *)` for `station_information`, both in UTC with `flexible_time_window = OFF`.
  - S3 object key layout: `raw/{feed}/dt={YYYY-MM-DD}/{feed}_{YYYYMMDDTHHMMSSZ}.json.gz`, using UTC `lastUpdatedOther`. Hive-partitioned by UTC date and naturally idempotent per `(feed, lastUpdatedOther)`.
  - Store raw JSON bytes unchanged, gzip-compressed (`ContentType=application/json`, `ContentEncoding=gzip`), with collector diagnostics (`fetched_at_utc`, `feed_last_updated`, `feed_age_seconds`, `station_count`, `raw_bytes`, `gzip_bytes`, `source_url`) stored in S3 object user metadata.
  - Validate schema structure strictly and fail loudly (`SchemaValidationError`) before writing to S3 if required fields are missing or malformed.
  - If `fetched_at - lastUpdatedOther > MAX_FEED_AGE_SECONDS` (default `900` s), **still archive the raw snapshot to S3** for evidence and then raise `StaleFeedError` so the Lambda `Errors` CloudWatch alarm notifies via SNS at \$0 extra custom-metric cost.
  - Configure the `Invocations < 1` alarm (15-min period) with `treat_missing_data = "breaching"` so complete scheduler stoppage triggers `ALARM` rather than silently sitting in `INSUFFICIENT_DATA`.
- **Alternatives considered:** Separate Lambdas per feed, wrapper envelope JSON modifying raw payloads, custom CloudWatch metrics for feed age.
- **Rationale:** One parameterized Lambda avoids duplicate deployment/alarm overhead. Keeping raw JSON bytes untouched guarantees exact replayability. Reusing Lambda's built-in `Errors` metric avoids custom CloudWatch metric charges (\$0.30/metric/mo).
- **Trade-off:** A stale upstream feed shows up as a Lambda error alongside HTTP/schema errors; CloudWatch Logs' structured JSON output distinguishes `StaleFeedError` from `SchemaValidationError` and fetch failures.

## ADR-007: Phase 2 DuckDB Raw Layer, Incremental Manifest & dbt Modeling Choices
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:**
  - **Local S3 cache + manifest-tracked loader (`velib-load`):** `sync_s3_raw` downloads only new/changed S3 `.json.gz` files into gitignored `data/raw/`. `raw.ingestion_manifest` tracks each loaded `s3_key` with `row_count` and `feed_last_updated_utc`. Each file is strictly validated via `schemas.py` **before** opening a DuckDB transaction, then loaded atomically with idempotent `DELETE` + vectorized `UNNEST` insert. `--rebuild` drops and reloads all raw tables cleanly from local raw files, followed by automatic `reconcile_raw_counts`.
  - **DuckDB 2.0.1 API & native timezone support:** Verified `TIMESTAMPTZ ... AT TIME ZONE 'Europe/Paris'` works natively on Windows in DuckDB 2.0.1 (no manual `icu` extension install needed), and `con.execute(...).fetchone()` is used instead of `duckdb.sql(...).fetchone()` (removed on Relation objects in DuckDB 2.0).
  - **Nearest-5-minute slot rounding in `int_expected_intervals`:** Round `feed_last_updated_utc` to the nearest 300s (`to_timestamp(round(epoch / 300.0) * 300)`) instead of flooring, because Vélib’ snapshots arrive around `:59:52Z` or `:00:02Z` due to upstream refresh jitter. Floor truncation would split `:59:52Z` into `:55:00Z` and create phantom gaps/duplicates.
  - **As-of station info join & fact retention:** `int_station_availability_enriched` joins `stg_station_status` to `stg_station_information` via valid-from/valid-to windows (with version 1 back-bounded so status snapshots arriving seconds before the first info snapshot still match). `fct_station_availability` retains **all** raw observations for exact 1:1 row reconciliation while setting `is_empty_*` and `is_full` to `NULL` for non-installed or non-renting/returning stations so SQL `AVG()` excludes them cleanly from rate denominators.
  - **No dummy holiday data:** `dim_date` computes real `Europe/Paris` calendar and DST offset/transition columns directly in DuckDB (`2027-03-28` spring-forward verified); French public holiday and Zone C school holiday flags are deferred until Phase 3 pulls the official government APIs.
  - **dbt 1.12 test syntax:** Use `data_tests:` with nested `arguments:` blocks for zero deprecation warnings.
- **Alternatives considered:** Direct S3 `httpfs` reading from dbt, floor-based 5-min bucketing, filtering non-operating stations out of `fct_station_availability`, hardcoding 2026–2027 holidays in SQL.
- **Rationale:** Local caching prevents repeated S3 GETs during development/rebuilds and guarantees offline reproducibility; preserving non-operating rows keeps lineage reconciliation exact and enables operational-outage analysis later.

## ADR-008: Phase 3 Airflow 3.4 `LocalExecutor`, Context APIs & DuckDB Concurrency Control
- **Date:** 2026-12-26
- **Status:** Accepted
- **Decision:**
  - **Airflow 3.4.1 `LocalExecutor` + Postgres 16:** Run `apache/airflow:3.4.1-python3.13` with `api-server`, `dag-processor`, `scheduler`, and `postgres:16` (no Redis, Celery, or Flower). Use Airflow 3's `airflow.sdk` Task SDK (`@dag`, `@task`, `get_current_context`) and `airflow backfill create` CLI.
  - **Isolated `/opt/dbt-venv` inside Airflow image:** Install `duckdb==2.0.1` + `python-dotenv==1.2.4` + `velib-pipeline` (`--no-deps`) into Airflow's Python (keeping Airflow's bundled `boto3`/`botocore` to satisfy `aiobotocore` pins), and install `dbt-core==1.12.8`, `dbt-duckdb==1.12.0`, and `duckdb==2.0.1` into `/opt/dbt-venv` to avoid `pydantic`/`click` conflicts.
  - **Single-writer DuckDB protection:** Set `max_active_runs=1` and route all 4 DAG tasks through a 1-slot Airflow pool (`duckdb_single_writer`) created in `airflow-init`.
  - **`@daily` UTC schedule with `catchup=True`:** Maps each DAG run 1-to-1 to S3 `dt=YYYY-MM-DD` partitions so missed days after laptop downtime catch up cleanly and idempotently.
  - **French school holiday API quirks (`data.education.gouv.fr`):** Exclude `population="Enseignants"` rows, convert UTC timestamps to `Europe/Paris` before extracting dates (preventing 1-day CET/CEST shifts), treat periods as half-open `[start_date_paris, end_date_paris_exclusive)`, and normalize single-day bridge days where `start_date == end_date` (e.g., `Pont de l'Ascension` `2027-05-07`) to a 1-day interval.
  - **Open-Meteo endpoint selection:** Use `api.open-meteo.com/v1/forecast` for dates within 60 days and `archive-api.open-meteo.com/v1/archive` for older historical dates.
  - **Full 24-hour `last_reported` lag confirmation (`n=435,092` installed rows):** `p50=32.8m`, `p90=57.5m`, `p95=60.0m`, `p99=68.3m`; share above threshold is `>60m: 5.02%`, `>90m: 0.99%`, `>120m: 0.99%`, `>24h: 0.94%`. Confirms `STALE_THRESHOLD_MINUTES=120` sits squarely on the flat plateau separating genuinely stale stations from the hourly reset heartbeat.
- **Alternatives considered:** CeleryExecutor with Redis, running `dbt-core` in Airflow's main Python env, `BashOperator` shell scripts instead of Task SDK Python tasks.
- **Rationale:** `LocalExecutor` keeps laptop memory usage modest; isolating dbt eliminates fragile transitive-dependency upgrades whenever Airflow updates.

## ADR-009: Phase 4 Quality Gates, Failure Testing & CI Strategy
- **Date:** 2026-12-26
- **Status:** Accepted
- **Decision:**
  - **Five automated warehouse quality gates (`velib-check` / `src/velib_pipeline/checks.py`):**
    1. `raw_to_fact_reconciliation` (manifest sums == raw tables == `fct_station_availability`, `0` duplicate keys)
    2. `data_freshness` (`MAX(feed_last_updated_utc)` within configurable `MAX_FRESHNESS_MINUTES`, default `180`; auto-skipped during historical Airflow backfills when `target_day < today_utc` so past runs do not falsely fail wall-clock freshness)
    3. `interval_coverage` (`int_expected_intervals` observed / expected >= `MIN_COVERAGE_PCT`, default `0.80`; logs up to 10 sample missing UTC slots)
    4. `stale_station_rate` (installed rows stale % <= `MAX_STALE_STATION_PCT`, default `0.15`)
    5. `station_count_sanity` (`dim_station` and latest snapshot station count >= `MIN_STATION_COUNT`, default `1000`)
  - **Opt-in SNS alerting:** When any gate fails and `ALERT_SNS_TOPIC_ARN` is configured, `notify_sns_alert` publishes a structured JSON failure report to SNS; CLI exits `1` and Airflow raises `QualityCheckError`.
  - **Offline end-to-end dbt integration tests (`tests/test_checks_and_failures.py`):** Builds deterministic gzipped GBFS + weather + holiday fixtures into `tmp_path`, runs real `dbt build` (isolated `--target-path`/`--log-path`), verifies all 5 quality gates, and deliberately injects time gaps, stale feeds/stations, duplicate fact rows, station drops, renamed fields, negative counts, bike-type mismatches, and corrupt gzip streams — all caught with zero AWS credentials.
  - **GitHub Actions CI (`.github/workflows/ci.yml`):** Uses `actions/checkout@v7.0.1` and `astral-sh/setup-uv@v10.4.2` (Python 3.13, `contents: read`) to run `uv sync --frozen`, `ruff check .`, `ruff format --check .`, `pytest -v`, and `dbt parse` (with `DUCKDB_PATH=":memory:"`) on pushes to `main`/`feat/**` and PRs to `main`.
- **Alternatives considered:** Third-party data-quality SaaS (Great Expectations / Soda), mocking dbt in CI instead of running real DuckDB builds, running wall-clock freshness checks unconditionally on backfills.
- **Rationale:** Custom DuckDB checks keep dependencies minimal and directly inspect the exact tables Power BI consumes; running real `dbt build` inside pytest catches SQL/adapter/macro regressions automatically on every PR.

## ADR-010: Phase 5 Analytical Marts, Weighted DAX & ZSTD Parquet Serving Layer
- **Date:** 2026-12-26
- **Status:** Accepted
- **Decision:**
  - **Six serving marts in `marts.*`:** `mart_overview_daily`, `mart_station_reliability`, `mart_hourly_patterns`, `mart_weather_holiday_hourly`, `mart_data_coverage_daily`, and `mart_interval_timeline`. Every rate mart ships **both** precomputed rates and additive integer numerators/denominators so Power BI DAX always uses `DIVIDE(SUM(...), SUM(...))` (never average-of-averages).
  - **Capacity-weighted priority score & guarded rankings:** `mart_station_reliability` ranks only eligible stations (`operating_snapshots > 0` and `operating_coverage_pct >= min_coverage_pct`, default `0.80`) using `priority_score = unavailability_rate × capacity` (prioritizing large, chronically empty or full stations that affect the most riders). Excluded stations get `NULL` ranks and an explicit `exclusion_reason` (`not_installed_or_operating` or `below_min_coverage`), enforced by `assert_excluded_stations_unranked.sql`.
  - **Atomic ZSTD Parquet exports (`velib-export`):** Exports 8 serving tables to `data/exports/parquet/*.parquet` via `.tmp` write → read-back row-count check → atomic rename, plus `export_manifest.json` containing coverage, exclusions, and required ODbL / CC-BY 4.0 / Licence Ouverte attributions. Wired as the 5th task (`export_marts`) in Airflow's daily DAG.
  - **Power BI serving package (`powerbi/`):** Provides Power Query M scripts (`load_parquet_m_queries.pq` using a single `ExportFolderPath` parameter), weighted DAX measures (`measures.dax` incl. dynamic exclusion & association caveat banners), `DATA_DICTIONARY.md`, and a 5-page dashboard build guide (`README.md`).
- **Alternatives considered:** Direct Power BI → DuckDB ODBC connector, CSV exports, ranking stations purely by raw unavailability % regardless of capacity.
- **Rationale:** Power BI reads ZSTD Parquet natively with typed schemas and tiny footprints (~172 KB for all 8 exported tables from 444k rows); weighting by capacity balances small-station noise against high-impact hubs like Gare du Nord and Bercy.
