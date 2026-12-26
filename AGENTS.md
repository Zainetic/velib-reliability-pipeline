# AGENTS.md — Vélib’ Station Reliability Pipeline

## Project Goal
Answer one core question:

> **Where and when do Vélib’ riders find no bike, or no free dock, and which stations should be prioritised?**

Every architecture, modeling, and analysis choice must serve this question. Prefer simple, well-reasoned solutions that the author can explain and defend in a data engineering / data analyst interview.

## Owner Context
- Software engineer (2+ years Java / FinTech), M2 student in FinTech & Data Science.
- Familiar with: Python, SQL, dbt, Snowflake, DuckDB, Docker, GitHub Actions, Power BI.
- New to: **Airflow** and **AWS** — explain concepts and trade-offs clearly as we go.

## Engineering Rules
- **Idempotent:** rerunning any task or date range yields the same result.
- **Unique grain:** one row per station per feed timestamp.
- **Time handling:** store UTC, analyse in `Europe/Paris`, handle daylight saving correctly.
- **Gaps:** record missing intervals explicitly; never forward-fill availability to hide them.
- **Stale data:** flag stations whose `last_reported` is old, with a configurable threshold.
- **Schema changes:** fail loudly on missing or renamed fields (never swallow drift silently).
- **Incremental loads:** process only new files, with a documented command to rebuild everything from raw.
- **Monitoring:** alert if collection stops or data goes stale.
- **No unnecessary complexity:** no Spark, Kafka, or Kubernetes.

## Metric & Analysis Rules
- **Empty rate:** share of observed, renting stations' snapshots with zero bikes (also report mechanical and electric separately).
- **Full rate:** share of observed, returning stations' snapshots with zero free docks.
- **Rush hours:** weekdays 07:00–10:00 and 17:00–20:00 (`Europe/Paris`), configurable.
- **Coverage:** share of expected snapshots actually collected; exclude stations/periods below minimum coverage from rankings and disclose exclusions.
- Exclude stations that are not installed or not operating.
- Never assume `num_bikes_available + num_docks_available == capacity` — verified false for 50.7% of stations in live feed inspection.
- Flag public holidays and Paris (Zone C) school holidays; analyse holiday and normal weekdays separately.
- Weather findings are associations, not causation; state sample size supporting each finding.
- Bike count deltas between snapshots mix rider trips and rebalancing trucks — never present them as demand.
- **Never invent or estimate results:** every number in the README, findings, or CV must trace to a reproducible query or log in the repo.

## Cost, Security & Data Licensing
- Check current pricing and free-tier terms, provide a monthly estimate, and get explicit approval before creating any AWS resource.
- Set an AWS Budget alert first.
- Least-privilege IAM (scoped to `eu-north-1` and `velib-reliability-*` resources), private S3 bucket, no secrets in Git, maintain `.env.example`.
- Keep IaC minimal (Terraform) and maintain a teardown script.
- Attribute all data sources in README and dashboard:
  - Vélib’ Métropole GBFS — **ODbL**
  - Open-Meteo (non-commercial free tier, `< 10,000` req/day) — **CC-BY 4.0**
  - French public holidays (`calendrier.api.gouv.fr`) & Paris school holidays (`data.education.gouv.fr`) — **Licence Ouverte**

## Collaboration Workflow
- Inspect real API responses before writing any schema; never assume field names or types from memory.
- Check current official docs and pin library/provider/runtime versions.
- Make small changes and explain the reason for each decision; commit in small, clear steps.
- Run code and tests directly and show real output; if something fails or is untested, state it clearly.
- Keep `DECISIONS.md` updated with choices and trade-offs.
- At the end of each phase, silently append three interview-style questions (on what was built in that phase) to `docs/interview_prep.md` for a full mock-interview review after Phase 6; still stop at the end of each phase, show evidence it works, and wait for go-ahead before starting the next phase.

## Git & Pull Request Workflow (All Phases)
1. **Branch per phase:** Before starting any new phase, pull the latest `main` and create a fresh feature branch named `feat/phase-<N>-<short-slug>` (e.g., `feat/phase-2-duckdb-dbt`). Keep commits small and clean.
2. **Pre-push hygiene & privacy check:** Before pushing a phase branch, verify that no secrets or sensitive files are tracked (`.env`, `infra/terraform.tfvars`, `*.tfstate*`, `.venv`, local `.duckdb` files). Also scrub personal details (email addresses, 12-digit AWS account IDs, local user paths) from all commit messages and PR descriptions since this is a public portfolio repo.
3. **Automatic PR preparation at the end of each phase:** Once a phase's exit criteria are verified with real output:
   - Push the branch to `origin`.
   - If GitHub CLI (`gh`) is installed and authenticated, open a PR into `main` automatically (`gh pr create`). Otherwise, output the ready-to-paste PR title and Markdown description.
   - Use this exact PR format:
     - **Title:** `feat(phase-<N>): <concise summary>`
     - **Sections:** `## Summary`, `## What Changed`, `## Key Findings / Decisions`, `## Verification` (real test/command outputs, scrubbed of secrets/account IDs), and `## Next Steps`.
4. **Pause before merging:** Never merge to `main` autonomously. Wait for the owner to review and merge the PR on GitHub, then switch back to `main`, pull, and branch for the next phase.

## Phase Progress

| Phase | Scope | Status | Exit Criteria |
|---|---|---|---|
| **0. Repo Init** | Git, `uv` env, `pyproject.toml`, `AGENTS.md`, `DECISIONS.md`, `.gitignore`, `.env.example` | **Done** | Clean repo initialized and committed |
| **1. Collect first** | Inspect feeds, AWS cost estimate & approval, Budget alert, IAM user, Terraform + Lambda + EventBridge Scheduler + S3 + CloudWatch/SNS alerts | **Done** (2.5h clean collection verified, controlled failure drill run, `last_reported` audited) | Files arriving in S3 every 5 min for several hours with no unexplained gaps |
| **2. Model** | Incremental S3 → DuckDB loader + rebuild CLI, dbt staging/intermediate/marts (`dim_station`, `dim_date`, `fct_station_availability`), tests | **Done** (40 S3 files / 54,936 status rows reconciled; 69/69 dbt checks & 24/24 pytest pass) | Row counts reconcile with raw files; all tests pass |
| **3. Orchestrate** | Local Airflow (`LocalExecutor` + Postgres in Docker Compose), Open-Meteo + holiday extraction, retries, backfill, catch-up | **Done** (Airflow 3.4.1 catch-up, stop/restart & backfill verified: 437,962 rows, 287/287 intervals, 0 duplicates, 96/96 dbt checks) | Stop/restart/rerun date range produces zero duplicates and preserves gaps |
| **4. Harden** | Coverage & freshness checks, threshold alerting, pytest drift/failure tests, Ruff, GitHub Actions CI | **Done** (`velib-check` 5 gates + SNS alerts, 42/42 pytest incl. e2e dbt & bad inputs, Ruff lint/format, GitHub Actions CI) | Deliberately bad inputs caught automatically |
| **5. Analyse** | Analytical marts, Parquet exports, 5-page Power BI dashboard | **In progress** (6 analytical marts, 134/134 dbt checks, ZSTD Parquet exports & Power BI package verified; `.pbix` visual assembly ready in Power BI Desktop) | All dashboard pages render from exported marts with coverage exclusions disclosed |
| **6. Communicate** | README with architecture diagram & setup, one-page findings summary + 3 recommendations | **Done** (`README.md`, `FINDINGS.md` + 3 recommendations, reproducible `scripts/generate_findings_metrics.py` verified) | Every reported number maps to a repo query or log |
