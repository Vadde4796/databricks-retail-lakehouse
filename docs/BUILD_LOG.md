# Build Log

A step-by-step record of how this lakehouse was built: what was done in each phase, why, what went wrong,
and where to see the result in the Databricks workspace. Newest phase at the bottom.

**Stack:** Azure Databricks · Unity Catalog · Lakeflow Declarative Pipelines · Auto Loader · COPY INTO ·
Databricks Asset Bundles · Databricks CLI · serverless compute

---

## Phase 0 — Environment setup (2026-12-01)

### Goal
A clean, repeatable foundation: CLI access, a version-controlled project, and an empty Unity Catalog structure.

### What was done
1. **Databricks CLI** (v1.28) installed with `winget`.
2. **Authentication** with a personal access token stored in profile `azure-retail` in `~/.databrickscfg`
   (14-day lifetime, outside the repo).
3. **Workspace checks** — workspace admin with `CREATE_CATALOG`; metastore uses **Default Storage**
   (Databricks-managed storage, no external location); one serverless SQL warehouse, `sql_wh` (2X-Small,
   auto-stop 10 min).
4. **Project skeleton** as a **Databricks Asset Bundle** (`databricks.yml` + `resources/*.yml`), so every
   job and pipeline is defined in code and deployed with `databricks bundle deploy`. Git initialised;
   `.gitignore` keeps credentials, downloaded data and caches out of the repo.
5. **Unity Catalog structure**

   ```
   retail_dev
   ├── landing   └── raw_files (volume)
   ├── bronze
   ├── silver
   ├── gold
   └── ops
   ```

### Problems and fixes
| Problem | Cause | Fix |
|---|---|---|
| `databricks auth login` waited forever | The sign-in browser window never opened | Switched to a personal access token |
| `catalogs create` refused: *"Metastore storage root URL does not exist"* | With Default Storage, a catalog can only be attached to it from the UI | Created `retail_dev` in Catalog Explorer; schemas and volumes via CLI. Documented in `setup/00_create_catalog.sql` |

### Where to see it
Catalog → `retail_dev` (each schema has a description).

---

## Phase 1 — Landing data (2026-12-02)

### Goal
Realistic retail files arriving day by day in a Unity Catalog volume, in different formats, so each
ingestion method in Phase 2 has a natural source.

### Data source
**dunnhumby — The Complete Journey**: one year of real loyalty-card shopping data (2,469 households,
~1.47M transaction lines, 8 related tables), published CC0 with the `completejourney` R package.
Chosen because loyalty-card households are the closest public equivalent of warehouse-club members.

### What was done
1. **Downloaded** 8 files (~15 MB, R `.rds`/`.rda` format) from the package's GitHub repo; read in Python with
   `pyreadr` (project virtual environment).
2. **Sampled** to a 10k–20k-rows-per-table budget (`scripts/sample_data.py`, seed 42):
   - Window: **Q1 2017** (90 days) · **60 households** that have demographics
   - Other tables trimmed to rows the sampled transactions reference

   | Table | Rows |
   |---|---|
   | transactions | 15,294 |
   | promotions | 14,944 |
   | coupons | 10,879 |
   | products | 6,856 |
   | campaigns | 278 |
   | demographics | 60 |
   | campaign_descriptions | 24 |
   | coupon_redemptions | 8 |

   Uploaded to `raw_files/_seed/` as Parquet.
3. **Reference-data notebook** (`01_generate_reference_data.py`) — adds what the dataset lacks:
   - **95 stores** with region (East/West/Central/South), city, format — needed later for row-level security
   - **Member list** as a change feed: demographics + home store, tier (Executive/Gold Star), and
     **fake** contact details (`member123@example.com`, `555-…`) for the column-masking demo
   - Products (Parquet), campaigns, campaign descriptions, coupons (CSV)
4. **Replay notebook** (`02_replay_next_days.py`) — simulates nightly feeds, releasing the next N days per run:

   | Feed | Format | Folder |
   |---|---|---|
   | Transactions | JSON lines | `transactions/date=YYYY-MM-DD/` |
   | Inventory snapshots (generated) | JSON lines | `inventory/date=…/` |
   | Coupon redemptions | CSV | `coupon_redemptions/date=…/` |
   | Promotions (weekly) | CSV | `promotions/week=NN/` |
   | Member changes: moves, tier changes, cancellations (generated) | CSV | `members/` |

   **Deliberately messy** so Phase 3 has real cleaning work: ~1% duplicate rows, an occasional null
   `household_id` or negative `quantity`, and a **new `payment_method` field from 2017-02-15** (schema evolution).
   Already-released days are skipped, so re-runs never duplicate data.
5. **Job `phase1_landing_data`** (serverless): reference data → replay 7 days. First run: ~1 minute, released
   **Jan 1–7**.

### Problems and fixes
| Problem | Cause | Fix |
|---|---|---|
| No coupon redemptions in the first week | Sampling kept the households' redemptions for all of 2017, not just Q1 | Filtered to the Q1 window; only 8 redemptions fall in Q1, first on Feb 17 |
| Random seed overflow in the replay notebook | 128-bit hash passed to `random_state` | Reduced it modulo 2³² |

### Where to see it
Catalog → `retail_dev` → `landing` → Volumes → `raw_files` · Jobs & Pipelines → `[dev …] phase1_landing_data`

---

## Phase 2 — Bronze layer (2026-12-02)

### Goal
Load every landing feed into bronze tables **exactly as received**, using the three Databricks ingestion
methods where each fits best. Every row carries `_source_file` and `_ingested_at` for lineage.

### What was done

| Method | Why here | Tables |
|---|---|---|
| **COPY INTO** (SQL, batch, idempotent) | Occasional full snapshots of reference data | `stores`, `products`, `campaign_descriptions` |
| **Auto Loader** (`cloudFiles`, `availableNow`) | High-volume daily feed; needs schema evolution | `transactions` |
| **Lakeflow streaming tables** (`read_files`) | Many small feeds, declared in SQL, managed by a pipeline | `members_changes`, `inventory`, `promotions`, `campaigns`, `coupons`, `coupon_redemptions` |

Details:
- **COPY INTO** (`03_bronze_copy_into.py`) — schemaless target tables with `mergeSchema`; re-running loads 0 rows
  because already-loaded files are skipped.
- **Auto Loader** (`04_bronze_autoloader_transactions.py`) — schema inferred and tracked in the new
  `ops.checkpoints` volume; IDs pinned to STRING with `schemaHints`; `addNewColumns` evolution (the job task
  has retries so the stream restarts with the new column); `_rescued_data` captures values that don't fit;
  `date` column from the folder names.
- **Lakeflow pipeline `bronze_streaming`** (`src/pipelines/bronze/bronze_streaming_tables.sql`, serverless) —
  six `CREATE OR REFRESH STREAMING TABLE … FROM STREAM read_files(...)` definitions.
  `coupon_redemptions` has an explicit schema because its folder is empty until Feb 17.
- **Job `bronze_ingestion`**: COPY INTO, Auto Loader and the pipeline as three **independent tasks that run in
  parallel** (each reads different folders and writes different tables). First run: ~1 minute.

### Result (Jan 1–7 released)

| Table | Method | Rows |
|---|---|---|
| stores | COPY INTO | 95 |
| products | COPY INTO | 6,856 |
| campaign_descriptions | COPY INTO | 24 |
| transactions | Auto Loader | 1,282 |
| members_changes | streaming table | 67 |
| inventory | streaming table | 1,271 |
| promotions | streaming table | 1,092 |
| campaigns | streaming table | 278 |
| coupons | streaming table | 10,879 |
| coupon_redemptions | streaming table | 0 (first redemption Feb 17) |

### Notes
- Tables named `__materialization_…` and `event_log_…` in `bronze` are created internally by Lakeflow.
- A small helper, `scripts/run_sql.ps1`, runs SQL checks on `sql_wh` from the terminal.

### Where to see it
Catalog → `retail_dev` → `bronze` (open `transactions` → Sample data) · Jobs & Pipelines →
`[dev …] bronze_streaming` (pipeline graph) and `[dev …] bronze_ingestion` (run history)

### Next
Phase 3 — Silver: types and deduplication, data-quality expectations with a quarantine table, and
AUTO CDC to build member history as SCD Type 2.
