# Decisions Log (ADRs)

Architecture and modeling choices, alternatives considered, and trade-offs.

---

## ADR-001: Architecture Stack & Proportionate Scope
- **Date:** 2026-12-25
- **Status:** Accepted
- **Decision:** Use EventBridge Scheduler → AWS Lambda (ARM64 Python 3.13) → S3 (`eu-west-3`) → local Apache Airflow (`LocalExecutor` + Postgres in Docker Compose) → DuckDB → dbt → exported Parquet marts → Power BI.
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
     - **License:** ODbL (attribution required in README and Power BI).
  2. **Open-Meteo (`api.open-meteo.com/v1/forecast`):**
     - Requested `temperature_2m`, `precipitation`, `rain`, `wind_speed_10m`, `weather_code` for Paris (`48.8566, 2.3522`) with `timezone=UTC`. Returns ISO 8601 hourly arrays with explicit `hourly_units`.
     - **License & limits:** Non-commercial free tier under **CC-BY 4.0** (attribution required), `< 10,000` calls/day, `< 5,000`/hour, `600`/min.
  3. **French Public Holidays (`calendrier.api.gouv.fr/jours-feries/metropole/{year}.json`):**
     - Returns a JSON object mapping `YYYY-MM-DD` → holiday name (11 entries for 2026). **License:** Licence Ouverte.
  4. **Paris School Holidays (`data.education.gouv.fr`, dataset `fr-en-calendrier-scolaire`, `zones="Zone C"` and `location="Paris"`):**
     - `start_date` and `end_date` are UTC timestamps representing **Paris local midnight** (e.g., `2017-10-20T22:00:00+00:00` in CEST summer time, `2017-11-05T23:00:00+00:00` in CET winter time). **Must convert to `Europe/Paris` before extracting calendar dates**, otherwise dates shift by 1 day.
     - **License:** Licence Ouverte.
