# Vélib’ Station Reliability Pipeline

An end-to-end data engineering and analytics pipeline answering one core question:

> **Where and when do Vélib’ riders find no bike, or no free dock, and which stations should be prioritised?**

Built to be simple, reproducible, idempotent, and interview-defensible — no Spark, Kafka, or Kubernetes where ~440k rows/day fits cleanly in DuckDB.

- **Findings & 3 Recommendations:** [FINDINGS.md](FINDINGS.md) (every number traces to [scripts/generate_findings_metrics.py](scripts/generate_findings_metrics.py))
- **Design Choices & Trade-offs (ADR-001 → ADR-010):** [DECISIONS.md](DECISIONS.md)
- **Power BI 5-Page Dashboard Package:** [powerbi/README.md](powerbi/README.md)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["External Open Data"]
        GBFS["Velib GBFS API (ODbL)"]
        OM["Open-Meteo Weather (CC-BY 4.0)"]
        HOL["French Public & Zone C Holidays (Licence Ouverte)"]
    end

    subgraph AWS["AWS eu-north-1 (24/7 Collection, <$0.10/mo est.)"]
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

**Why this split?** Live Vélib’ snapshots are lost forever if missed, so collection runs 24/7 in AWS (`eu-north-1`) even when the laptop is off. Weather and holiday calendars support historical retrieval, so Airflow fetches them locally alongside incremental S3 loading, dbt transformation, quality gating, and Parquet export.

---

## Verified Snapshot of Results

> Current sample spans **`2026-12-25 20:55 CET` → `2026-12-26 21:55 CET`** (`2` holiday days: `public_holiday` + `weekend`). Normal Paris weekdays begin `2027-01-04`. Reproduce with `uv run python scripts/generate_findings_metrics.py`.

| Metric | Value | Source Query |
|---|---:|---|
| 5-min intervals collected | **`301 / 301` (`100.00%`, `0` gaps)** | `Q7` |
| Station-snapshot rows (`raw` == `fct`) | **`459,326`** (`452,403` operating) | `Q1` / `velib-check` |
| Stations ranked / excluded | **`1,503` ranked / `23` excluded** | `Q2` |
| Empty rate (total / mechanical / e-bike) | **`1.90%` / `14.58%` / `8.47%`** | `Q1` |
| Full rate / overall unavailability | **`2.00%` / `3.90%`** | `Q1` |
| `bikes + docks != capacity` | **`44.74%`** (`43.70%` `<`, `1.04%` `>`) | `Q7` |
| Installed stale rate (`>120m`) | **`0.99%`** (`n=456,316`) | `Q8` |
| Automated checks | **`45` pytest** (incl. e2e `dbt build`) · **`134` dbt** · **CI green** | CI / local runs |

---

## Repository Structure

```text
velib/
├── .github/workflows/ci.yml        # GitHub Actions: Ruff, pytest (+ e2e dbt), dbt parse
├── airflow/                        # Airflow 3.4.1 (LocalExecutor + Postgres 16) + daily DAG
│   ├── Dockerfile                  # Isolated /opt/dbt-venv preserving Airflow boto3 pins
│   ├── docker-compose.yml
│   └── dags/velib_pipeline_dag.py  # 5 tasks behind 1-slot duckdb_single_writer pool
├── collector/handler.py            # Zero-dep Lambda collector (stdlib + runtime boto3)
├── dbt/                            # dbt-duckdb project (staging / intermediate / marts)
│   ├── models/
│   └── tests/                      # 7 singular invariant & reconciliation tests
├── infra/                          # Minimal Terraform IaC (eu-north-1) + teardown.ps1
├── powerbi/                        # 5-page guide, M queries, weighted DAX, data dictionary
├── scripts/
│   └── generate_findings_metrics.py # Reproducible Q1–Q8 SQL queries backing FINDINGS.md
├── src/velib_pipeline/             # Typed CLI package (load, context, checks, export)
├── tests/                          # Unit, bad-input drift, e2e dbt, export & findings tests
├── DECISIONS.md                    # Architecture Decision Records (ADR-001 to ADR-010)
├── FINDINGS.md                     # One-page findings summary + 3 recommendations
├── pyproject.toml & uv.lock        # Pinned Python 3.13 environment
└── .env.example                    # Non-secret configuration template
```

---

## Setup & Usage

### 1. Local Environment
```powershell
uv sync
Copy-Item .env.example .env   # fill in your VELIB_S3_BUCKET and local paths
```

### 2. AWS Collector (Terraform, `eu-north-1`)
Requires an AWS CLI profile (`velib`) with least-privilege permissions scoped to `eu-north-1` and `velib-reliability-*`, plus a billing budget alert configured first.
```powershell
Copy-Item infra/terraform.tfvars.example infra/terraform.tfvars
terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply
```
To safely empty the S3 bucket and destroy all AWS resources:
```powershell
./infra/teardown.ps1
```

### 3. Run the Pipeline Manually (Incremental & Full Rebuild)
```powershell
# Incremental S3 sync + validated DuckDB load (skips already-loaded objects)
uv run velib-load --sync

# Documented full rebuild from cached raw gzipped files
uv run velib-load --no-sync --rebuild

# Paris hourly weather (Open-Meteo) + French public & Zone C school holidays
uv run velib-extract-context --date-from 2026-12-25 --date-to 2026-12-26

# Transform & test all 16 dbt models (118 data tests)
uv run dbt build --project-dir dbt --profiles-dir dbt

# Run 5 automated quality gates (reconciliation, freshness, coverage, staleness, station count)
uv run velib-check

# Export 8 ZSTD Parquet serving marts + export_manifest.json for Power BI
uv run velib-export

# Reproduce every metric in FINDINGS.md and README.md
uv run python scripts/generate_findings_metrics.py
```

### 4. Local Airflow 3.4.1 Orchestration (Docker Compose)
```powershell
docker compose --env-file .env -f airflow/docker-compose.yml up -d --wait
# Airflow UI: http://localhost:8080 (airflow / airflow, local dev only)

# Backfill a date range idempotently (Airflow 3 CLI)
docker compose --env-file .env -f airflow/docker-compose.yml exec -T airflow-scheduler `
  airflow backfill create --dag-id velib_reliability_pipeline `
  --from-date 2026-12-25T00:00:00Z --to-date 2026-12-25T23:59:59Z `
  --reprocess-behavior completed

# Stop cleanly (Postgres history persists in named volume)
docker compose --env-file .env -f airflow/docker-compose.yml down
```

### 5. Power BI Dashboard
Follow [powerbi/README.md](powerbi/README.md) to load the 8 Parquet files from `data/exports/parquet/` using [powerbi/load_parquet_m_queries.pq](powerbi/load_parquet_m_queries.pq) and weighted measures from [powerbi/measures.dax](powerbi/measures.dax).

---

## Key Engineering Highlights
- **Idempotency & explicit gaps:** Hive-partitioned S3 keys (`raw/{feed}/dt=YYYY-MM-DD/{feed}_{UTC}.json.gz`), manifest-tracked DuckDB loading, atomic `DELETE` + vectorized `UNNEST` inserts, and a complete 5-minute UTC spine (`int_expected_intervals`) that never forward-fills missing snapshots.
- **Timezone & DST correctness:** All timestamps stored in UTC and analyzed in `Europe/Paris`; `dim_date` computes DST offsets and transition days natively in DuckDB (`2027-03-28` spring-forward verified). School holiday UTC midnight boundaries are converted to `Europe/Paris` before date extraction.
- **Fail loudly on schema drift:** Strict validation in both Lambda (`collector/handler.py`) and local loader (`src/velib_pipeline/schemas.py`) rejects missing/renamed fields, bool-as-int, duplicate `station_id`s, camelCase/snake_case mismatches, and corrupt gzip streams before writing to DuckDB.
- **DuckDB concurrency safety in Airflow:** `max_active_runs=1` and a 1-slot `duckdb_single_writer` pool eliminate write-lock collisions during catch-up and backfills.
- **Observability & CI:** CloudWatch `Errors >= 1` + `Invocations < 1` (`treat_missing_data = "breaching"`) alarms alert via SNS; `velib-check` enforces 5 post-dbt quality gates; GitHub Actions CI runs Ruff lint/format, pytest (including real `dbt build` on synthetic fixtures with deliberately bad inputs), and `dbt parse` with `contents: read` permissions.

---

## Quality Checks
```powershell
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
uv run dbt test --project-dir dbt --profiles-dir dbt
```

---

## Limitations
- **Holiday-window baseline:** Initial live results reflect `2026-12-25`–`2026-12-26` (holiday + weekend). Normal weekdays starting `2027-01-04` should be included before drawing commuter-peak conclusions.
- **Capacity invariant:** `num_bikes_available + num_docks_available != capacity` for `44.74%` of observed rows — never infer free docks from capacity.
- **Rebalancing vs. rider demand:** Snapshot bike-count deltas combine rider trips and rebalancing trucks and cannot be interpreted as pure demand.
- **Observational weather data:** Weather breakdowns report sample sizes and represent associations, not causation.
- **Local orchestration:** Airflow runs locally when the host machine is on; `catchup=True` recovers missed days from S3 automatically on restart.

---

## Data Sources & Licensing
- **Vélib’ Métropole GBFS** (`station_information`, `station_status`) — Open Database License (**ODbL**)
- **Open-Meteo** (non-commercial free tier, `< 10,000` req/day) — **CC-BY 4.0**
- **French public holidays** (`calendrier.api.gouv.fr`) & **Paris (Zone C) school holidays** (`data.education.gouv.fr`) — **Licence Ouverte**
