# NYC Taxi — dbt-databricks Analytics (Incremental Refresh & SCD Type 2)

A **dbt Core** + **dbt-databricks** project on **Databricks** (Delta Lake & Unity Catalog) demonstrating layered (`staging → marts`) transformations, simulated incremental refresh via `nyctaxi_sim` / `trips_sim`, `MERGE` logic (`WHEN MATCHED` / `WHEN NOT MATCHED`), data quality tests, and SCD Type 2 snapshots (`scd_zones`).

Adapted from the layered [nyc-taxi-dbt](https://github.com/OliveriGuido/nyc-taxi-dbt) architecture on Databricks and extended with simulated incremental testing and SCD Type 2 workflows.

---

## Stack

- **dbt Core** (`dbt-databricks`)
- **Databricks** (Delta Lake, Unity Catalog — `workspace.taxi_demo`)
- **Simulated source & base data**: `nyctaxi_sim` source (`workspace.taxi_demo.trips_sim`) seeded/sampled from `samples.nyctaxi.trips`
- **SCD Type 2 snapshotting, data tests, and CI workflows**: `scd_zones` dbt snapshot (`check` strategy), data quality tests, and GitHub Actions (`ci.yml`)

---

## Architecture & Incremental / SCD Type 2 Flow

Dependencies are resolved automatically via `source()` and `ref()`. `stg_trips` reads from the `nyctaxi_sim` source (`trips_sim`), feeding incremental and table marts, while `zones` feeds the SCD Type 2 snapshot `scd_zones`.

```text
samples.nyctaxi.trips (reference dataset)
        │
        ▼ (create / simulate test rows)
nyctaxi_sim.trips_sim (source)
        │
        ▼
   stg_trips (staging · view)               ← cleaning + derived columns (date, hour, duration)
        │
        ├──────────────► daily_metrics (mart · incremental MERGE)
        └──────────────► hourly_patterns (mart · table)

   zones (seed) ──────► scd_zones (snapshot · SCD Type 2 check strategy)
```
## Layers

| Layer | Object | Materialization | Purpose |
|-------|--------|-----------------|---------|
| Source | `nyctaxi_sim.trips_sim` | table | Simulated NYC taxi trips for incremental testing |
| Staging | `stg_trips` | view | Filtering + derived columns (`pickup_date`, `pickup_hour`, trip duration) |
| Mart | `daily_metrics` | **incremental** | Daily aggregated KPIs (`total_trips`, revenue, avg fare) via `MERGE` |
| Mart | `hourly_patterns` | table | Trip patterns by hour of day (`pickup_hour`, `total_trips`) |
| Seed | `zones` | table | Zone lookup seed data |
| Snapshot | `scd_zones` | snapshot | SCD Type 2 historical tracking (`dbt_valid_from`, `dbt_valid_to`) |

---

## Key Analytics Engineering Patterns

### 1. Simulated Source (`nyctaxi_sim` & `trips_sim`) for Incremental Testing

- Instead of mutating `samples.nyctaxi.trips` directly, a simulated table (`workspace.taxi_demo.trips_sim`) is created from `samples.nyctaxi.trips` and registered under the `nyctaxi_sim` source in `_sources.yml`:

```sql
CREATE OR REPLACE TABLE workspace.taxi_demo.trips_sim AS
SELECT *
FROM samples.nyctaxi.trips
LIMIT 1000;
```

Inserting new trip rows or updating fares/timestamps in `trips_sim` lets you deterministically test incremental behavior—including verifying how `daily_metrics` handles new dates, updates matching dates, or handles historical date slices (`--full-refresh` when a recreated test slice drops older dates).

- **Re-aligning incremental tables after source/slice changes:** Because `daily_metrics` is incremental while `stg_trips` dynamically queries the active source (`nyctaxi.trips` vs. `nyctaxi_sim.trips_sim`), switching sources or test slices can leave `pickup_date` rows in `daily_metrics` that no longer appear in `stg_trips` and cause the `relationships` test to fail. Run `dbt build --profiles-dir . --target ci --full-refresh` (or clean up test rows first) to rebuild `daily_metrics` cleanly against the active source slice.

### 2. Incremental Refresh, `if` Condition, and `MERGE` (`WHEN MATCHED` / `WHEN NOT MATCHED`)

- **`{% if is_incremental() %}`**: On subsequent runs (without `--full-refresh`), `daily_metrics` filters incoming staging records to a recent/target window (such as `pickup_date >= (SELECT MAX(pickup_date) FROM {{ this }})`) rather than scanning and rebuilding the entire table.
- **`MERGE` with `WHEN MATCHED` and `WHEN NOT MATCHED`**: With `unique_key` configured on `daily_metrics`, `dbt-databricks` compiles a Delta `MERGE` statement against the target Delta table:
  - **`WHEN MATCHED`**: Updates existing daily metric rows when matching `unique_key` records change within the incremental window.
  - **`WHEN NOT MATCHED`**: Inserts newly observed keys/dates that do not yet exist in `daily_metrics`.

You can inspect whether a run executed a `MERGE` or `CREATE OR REPLACE` in Databricks SQL Editor using:

```sql
DESCRIBE HISTORY workspace.taxi_demo.daily_metrics;
```
#### Testing Incremental `MERGE` (`WHEN MATCHED` & `WHEN NOT MATCHED`):

In the `MERGE` operation on `daily_metrics`, the **source** is the filtered/aggregated incremental staging input from `stg_trips` (fed from `workspace.taxi_demo.trips_sim`) and the **target** is `workspace.taxi_demo.daily_metrics`. 

When a new trip record is added to the **source** table `trips_sim` (and passes `stg_trips` filters: `trip_distance > 0 AND fare_amount > 0 AND fare_amount < 500 AND tpep_pickup_datetime < tpep_dropoff_datetime`), it **inserts** a new row in `daily_metrics` if its `pickup_date` is not yet in the target table (`WHEN NOT MATCHED`), or **updates** the existing daily row in `daily_metrics` if that `pickup_date` already exists (`WHEN MATCHED`).

1. **Test `WHEN NOT MATCHED` (insert a new date):**

   ```sql
   INSERT INTO workspace.taxi_demo.trips_sim
     (tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, fare_amount, pickup_zip, dropoff_zip)
   VALUES
     (TIMESTAMP '2016-03-01 10:00:00', TIMESTAMP '2016-03-01 10:15:00', 3.5, 15.00, 10001, 10016);
   ```

2. **Test `WHEN MATCHED` (update an existing date's metric):**

   ```sql
   UPDATE workspace.taxi_demo.trips_sim
   SET fare_amount = fare_amount + 10.00
   WHERE CAST(tpep_pickup_datetime AS DATE) = DATE '2016-03-01'
     AND fare_amount + 10.00 < 500;
   ```



### 3. SCD Type 2 Snapshots (`scd_zones`)

`scd_zones` uses dbt snapshots (`check` strategy) over the `zones` seed to preserve point-in-time history when dimension attributes change, populating `dbt_valid_from` and `dbt_valid_to` (`NULL` for currently active records).

### 4. Data Quality Tests, CI/CD & Documentation (`dbt docs generate`)

- Built-in tests (`not_null`, `unique`, `accepted_values`, `relationships`) validate grain, non-null constraints, valid hours (`0`–`23`), and referential integrity during `dbt build`.
- In GitHub Actions, running `dbt docs generate --profiles-dir . --target ci` connects to the Databricks SQL warehouse (`DBT_HOST` and `DBT_HTTP_PATH` supplied via repository secrets) and queries the live Unity Catalog objects (`workspace.taxi_demo`, such as `daily_metrics`, `hourly_patterns`, `scd_zones`, and `stg_trips`) to build `manifest.json`, `catalog.json`, and `index.html`. Rather than serving docs inside the runner (which would block the job), the generated artifacts can be published with `actions/upload-artifact` or deployed to GitHub Pages, and the underlying tables can be queried directly in Databricks SQL Editor against `workspace.taxi_demo` (for example, querying `workspace.taxi_demo.daily_metrics` or running `DESCRIBE HISTORY workspace.taxi_demo.daily_metrics;`) to verify the exact data behind the documented models.

---

## How to Run

Run from the project directory (`nyc_taxi_dbt_SCD_Type2`) using your dbt environment (`dbt` or `& "$env:APPDATA\rosetta-dbt-studio\venv\Scripts\dbt.exe"` on Windows):

### PowerShell Environment Variables (`dev`)

Set session environment variables in PowerShell before running `dbt` locally (using `${env:...}` for variable names containing hyphens):

```powershell
${env:db-host-Datbricks_taxi_demo}     = "<your-workspace-host>"
${env:db-httppath-Datbricks_taxi_demo} = "<your-sql-warehouse-http-path>"
${env:db-token-Datbricks_taxi_demo}    = "<your-databricks-pat>"
${env:db-catalog-Datbricks_taxi_demo}  = "workspace"
${env:db-schema-Datbricks_taxi_demo}   = "taxi_demo"
```

### Repository Secrets & Variables (`Settings`)

In your GitHub repository, go to **Settings → Security → Secrets and variables → Actions** and add repository secrets (and variables if needed) for `.github/workflows/ci.yml`:

- `DBT_HOST`
- `DBT_HTTP_PATH`
- `DBT_TOKEN`

### dbt Commands

```bash
# 1. Verify Databricks connection & profile
dbt debug --target dev

# 2. Run + test models, seeds, and snapshots in DAG order
dbt build --target dev

# 3. Full refresh when testing shifted/recreated trip slices
dbt build --target dev --full-refresh

# 4. Run SCD Type 2 snapshot independently
dbt snapshot --target dev

# 5. Run CI profile locally or in GitHub Actions
dbt build --profiles-dir . --target ci

# 6. Generate and serve docs
dbt docs generate --profiles-dir . --target ci
dbt docs serve
```

Connection settings in `profiles.yml` use `{{ env_var(...) }}` placeholders (and GitHub Actions secrets `DBT_HOST`, `DBT_HTTP_PATH`, `DBT_TOKEN` in CI) so credentials are never committed to Git.

---

## Production Considerations

In production, scheduled orchestrators (such as Databricks Workflows/Jobs, dbt Cloud, Airflow, or Dagster) would run incremental builds on a schedule, manage historical backfills/late-arriving data windows explicitly, and enforce CI checks on pull requests.

---

## Notes

Built as a hands-on analytics engineering project on Databricks to practice incremental `MERGE` semantics, test simulation with `nyctaxi_sim` / `trips_sim`, SCD Type 2 snapshotting, data tests, and CI workflows.
