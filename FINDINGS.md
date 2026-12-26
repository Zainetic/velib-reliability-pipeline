# Vélib’ Station Reliability — One-Page Findings Summary

> **Core Question:** Where and when do Vélib’ riders find no bike, or no free dock, and which stations should be prioritised?

Every figure below traces directly to a reproducible query (`Q1`–`Q8`) in [scripts/generate_findings_metrics.py](scripts/generate_findings_metrics.py), runnable via `uv run python scripts/generate_findings_metrics.py` against `data/velib.duckdb` and `data/exports/parquet/*.parquet`.

> **Sample Scope & Honest Disclosure (`Q1`, `Q7`):** This baseline report covers **26 hours across 2 holiday days** — `2026-12-25 20:55 CET` (`public_holiday`, `37` slots) through `2026-12-26 21:55 CET` (`weekend`, `264` slots) — totaling **`301 / 301` 5-minute intervals (`100.00%` coverage, `0` gaps)** and **`459,326` station-snapshot rows** (`452,403` operating). Normal Paris workweeks resume **`2027-01-04`**; re-running `velib-load`, `dbt build`, `velib-export`, and `scripts/generate_findings_metrics.py` refreshes every table and finding automatically as normal weekdays accumulate.

---

## Key Findings

### 1. Network Reliability & Mechanical vs. E-Bike Asymmetry (`Q1`, `Q4`)
- Across `452,403` operating snapshots, overall **unavailability rate** (empty while renting OR full while returning) was **`3.90%`** — split almost evenly between **full stations (`51.27%`, `9,036` snapshots, `2.00%` rate)** and **empty stations (`48.73%`, `8,588` snapshots, `1.90%` rate)**.
- Headline empty rate masks a sharp **fleet-type gap**: only **`1.90%`** of renting snapshots had zero bikes overall, yet **`14.58%` had zero mechanical bikes** and **`8.47%` had zero e-bikes** (`2026-12-25`: `15.51%` mech vs. `7.15%` e-bike; `2026-12-26`: `14.44%` mech vs. `8.66%` e-bike).
- Among `1,503` eligible stations, **`199` stations (`13.2%`)** had zero mechanical bikes in **`≥ 50%`** of snapshots (vs. `54` for e-bikes).

### 2. Where Riders Are Affected Most — Top 10 Priority Stations (`Q2`, `Q3`)
- **Exclusions (`Q2`):** **`1,503` stations ranked** (`included`, all at `100.0%` coverage); **`23` stations excluded** (`not_installed_or_operating`). Rankings use `priority_score = unavailability_rate × capacity` to reflect rider impact rather than small-station noise.
- **6 of the Top 10** are exclusively **full** (`0.0%` empty), clustered around major rail hubs and business districts (Gare du Nord appears twice: `#3` and `#9`, alongside Bercy and Miromesnil). **4 of the Top 10** are exclusively **empty**:

| Rank | Code | Station | Cap | Empty % (Mech / E-Bike) | Full % | Unavail % | Score | Dominant Issue |
|---:|---|---|---:|---|---:|---:|---:|---|
| 1 | `13019` | Fernand Braudel - Vincent Auriol | 64 | `0.00%` (`0.00%` / `0.00%`) | **`45.51%`** | `45.51%` | `29.13` | `full_only` |
| 2 | `16129` | Ceinture du Lac Inferieure - Saint-Cloud | 42 | **`65.12%`** (`69.44%` / `65.12%`) | `0.00%` | `65.12%` | `27.35` | `empty_only` |
| 3 | `10107` | Gare du Nord - Hôpital Lariboisière | 49 | `0.00%` (`0.00%` / `0.00%`) | **`51.83%`** | `51.83%` | `25.40` | `full_only` |
| 4 | `8025` | Miromesnil - La Boétie | 35 | `0.00%` (`0.00%` / `0.00%`) | **`61.13%`** | `61.13%` | `21.40` | `full_only` |
| 5 | `12105` | Bercy - Villot | 33 | `0.00%` (`0.00%` / `0.00%`) | **`62.46%`** | `62.46%` | `20.61` | `full_only` |
| 6 | `16002` | Pergolèse - Malakoff | 38 | **`53.82%`** (`70.43%` / `53.82%`) | `0.00%` | `53.82%` | `20.45` | `empty_only` |
| 7 | `23203` | Division Leclerc - Kléber | 25 | **`80.40%`** (`100.00%` / `80.40%`) | `0.00%` | `80.40%` | `20.10` | `empty_only` |
| 8 | `6107` | Place Alphonse Deville | 23 | `0.00%` (`0.00%` / `0.00%`) | **`85.71%`** | `85.71%` | `19.71` | `full_only` |
| 9 | `10033` | Gare du Nord - Saint-Vincent de Paul | 24 | `0.00%` (`0.00%` / `0.00%`) | **`79.07%`** | `79.07%` | `18.98` | `full_only` |
| 10 | `20036` | Ménilmontant - Pelleport | 32 | **`58.47%`** (`86.38%` / `60.80%`) | `0.00%` | `58.47%` | `18.71` | `empty_only` |

### 3. When Unavailability Peaks (`Q5`, `Europe/Paris`)
- On Saturday (`weekend`, `n=1` day, `11–12` snapshots/hour), unavailability peaks sharply in the **late afternoon** and bottoms out overnight:
  - **Worst 3 hours:** `17:00` (**`5.18%`**, `2.91%` empty / `2.28%` full), `16:00` (**`4.86%`**), `14:00` (**`4.62%`**).
  - **Best 3 hours:** `01:00` (**`3.24%`**), `03:00` (**`3.29%`**), `05:00` (**`3.32%`**).

### 4. Weather & Holiday Context (`Q6` — Associations Only, Not Causation)
- Across the `26` observed hours in this holiday sample (`is_precipitating = false` across all `26` overlapping hours; `0` measurable-rain hours overlapped the snapshot window):
  - `clear_or_cloudy` (`16` hrs, `n=288,576` operating snapshots): `empty=2.06%`, `full=1.96%`, `unavail=4.02%`.
  - `drizzle_or_rain` WMO code (`10` hrs, `n=163,827` operating snapshots): `empty=1.61%`, `full=2.07%`, `unavail=3.68%`.
- Because `n=26` hours spans only two non-working holiday days, these differences reflect **short-window observational associations**, not causal weather effects.

### 5. Data Quality & Feed Diagnostics (`Q7`, `Q8`)
- **Capacity invariant falsified:** Across `459,326` checked rows, **`44.74%`** violated `num_bikes_available + num_docks_available == capacity` (`43.70%` below capacity = `200,745` rows; `1.04%` above = `4,778` rows). Never derive free docks from capacity.
- **Staleness heartbeat (`Q8`, `n=456,316` installed rows):** Vélib’s `last_reported` resets roughly once per hour (`p50=32.9m`, `p90=57.4m`, `p95=60.0m`, `p99=68.3m`). Share flagged drops sharply from `4.93%` (`>60m`) to a flat plateau at **`0.99%` (`>90m` and `>120m`)** and `0.94%` (`>24h`), empirically justifying `STALE_THRESHOLD_MINUTES=120`.

---

## Three Evidence-Backed Recommendations

1. **Prioritise pre-peak dock clearance at high-capacity, chronically full rail/hub stations.**
   Six of the top 10 priority stations (`Q3`) are `full_only` — notably `#1 13019` Fernand Braudel (`64` docks, `45.51%` full), `#3 10107` Gare du Nord - Lariboisière (`49` docks, `51.83%` full), `#4 8025` Miromesnil (`35` docks, `61.13%` full), and `#5 12105` Bercy - Villot (`33` docks, `62.46%` full). Clearing docks before the **`14:00–18:00 CET`** peak (`Q5`) addresses **`51.27%`** of all network unavailability (`Q4`). *(Re-evaluate for weekday 07:00–10:00 and 17:00–20:00 rush hours once normal weekdays from `2027-01-04+` accumulate.)*
2. **Switch rebalancing triggers from total-bike counts to separate mechanical and e-bike floors.**
   Monitoring total bikes hides a **`7.7×`** mechanical stockout gap (`14.58%` mechanical-empty vs. `1.90%` total-empty, `Q1`), with **`199` stations** empty of mechanical bikes `≥ 50%` of the time (`Q4`). Setting bike-type-specific replenishment thresholds prioritizes stations like `23203` (`100.00%` mechanical-empty) and `20036` (`86.38%` mechanical-empty) before riders are forced onto e-bikes only.
3. **Audit the `23` non-operating stations and persistent `>24h` stale/capacity-mismatch docks.**
   `23` stations are currently excluded from service (`Q2`), **`0.94%`** of installed snapshots have `last_reported > 24h` (`Q8`), and **`43.70%`** of rows report fewer `bikes + docks` than nominal capacity (`Q7` — e.g., out-of-service docks or broken bikes). Auditing high-mismatch hubs distinguishes genuine demand-supply imbalance from hardware maintenance bottlenecks.

---

## Limitations & Attributions
- **Caveats:** Snapshot bike-count deltas mix rider trips and rebalancing trucks and are **not** presented as demand. Weather comparisons are observational associations on a 26-hour holiday sample.
- **Data Sources:** Vélib’ Métropole GBFS (**ODbL**) · Open-Meteo non-commercial API, `< 10,000` req/day (**CC-BY 4.0**) · French public holidays (`calendrier.api.gouv.fr`) & Paris Zone C school holidays (`data.education.gouv.fr`, **Licence Ouverte**).
