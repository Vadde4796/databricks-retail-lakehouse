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
2. **Authentication** with a personal access token stored in profile `azure-retail` in `~/.databrickscfg`,
   outside the repo.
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

---

## Phase 3 — Silver layer (2026-12-04)

### Goal
Turn bronze into clean, typed, trustworthy tables: duplicates removed, bad rows kept out of silver (and kept in
quarantine so nothing is silently lost), and full member history.

### What was done
One Lakeflow pipeline, **`silver_pipeline`** (serverless, triggered), with two source files.

| File | Tables | Technique |
|---|---|---|
| `src/pipelines/silver/silver_transactions.py` (Python) | `transactions`, `transactions_quarantine` | Streaming de-duplication on (basket_id, product_id) with a 3-day watermark (`dropDuplicatesWithinWatermark`); expectations at three levels |
| `src/pipelines/silver/silver_tables.sql` (SQL) | `members` | **AUTO CDC … STORED AS SCD TYPE 2**, keyed by household_id, sequenced by change_ts |
| same | `inventory`, `promotions`, `coupon_redemptions` | Streaming tables (only new bronze rows each run), with expectations |
| same | `stores`, `products`, `campaign_descriptions`, `campaigns`, `coupons` | Materialized views: latest version per key (`QUALIFY row_number()`), or `DISTINCT` |

Data-quality rules on transactions:

| Level | Rule | Effect |
|---|---|---|
| FAIL | `basket_id IS NOT NULL`, `transaction_timestamp IS NOT NULL` | Stops the update: the feed is broken |
| DROP | `household_id IS NOT NULL`, `quantity >= 0`, `sales_value >= 0` | Row kept out of silver; the quarantine table has it with `failed_rules` |
| WARN | `quantity > 0` | Counted only. 79 zero-quantity lines exist in the real source data, so they are kept |

Other cleaning: `stores.store_id` and `campaign_descriptions.campaign_id` cast from INT to STRING (the type used
everywhere else); `inventory.snapshot_date` cast from text to DATE. Silver keeps `_source_file` / `_ingested_at` from
bronze and adds `_processed_at`. Transactions take every bronze column except `_rescued_data`, so the
`payment_method` column arriving on Feb 15 will flow into silver without a code change.

`ops.v_load_audit` now covers silver's incremental tables as well (column `layer`). Checks are in
`src/sql/checks/silver_checks.sql`.

### Problems and fixes
| Problem | Cause | Fix |
|---|---|---|
| A "quantity > 0" rule would have dropped real data | The source has 79 genuine zero-quantity lines | Quarantine only negative quantities; zero is a warning |
| The negative-quantity row never reached the silver rule | The replay makes that bad row from a duplicate line, so de-duplication removed it first | Quarantine reads bronze *before* de-duplication, so it is still caught there |
| `coupons` has 490 fewer rows than bronze | The source repeats some (coupon, product, campaign) rows exactly | `DISTINCT` in the silver view; this is expected |

The first run succeeded without errors (about 40 seconds).

### Result (Jan 1–7)

| Table | Rows | Note |
|---|---|---|
| transactions | 1,270 | 1,282 bronze − 10 duplicates − 2 without a member id; 3 zero-quantity warnings |
| transactions_quarantine | 3 | 2 × `household_present`, 1 × `quantity_not_negative` |
| members | 67 | 60 members, 60 current versions + 7 closed (moves and tier changes in week 1) |
| inventory | 1,271 | |
| promotions | 1,092 | |
| coupon_redemptions | 0 | first redemption Feb 17 |
| stores / products / campaign_descriptions | 95 / 6,856 / 24 | |
| campaigns / coupons | 278 / 10,389 | |

No duplicate (basket, product) keys are left in silver.transactions.

### Where to see it
Jobs & Pipelines → `[dev …] silver_pipeline` (graph, and the **Data quality** tab with pass/fail per rule) ·
Catalog → `retail_dev` → `silver` · `SELECT * FROM retail_dev.ops.v_load_audit`

### Next
Phase 4 — Gold: star schema (dimensions + `fact_sales`, with a point-in-time join to the member's version) and
business tables as materialized views.

---

## Phase 4 — Gold layer (2026-12-04)

### Goal
Analytics-ready tables: a star schema that answers "who bought what, where and when" correctly over time, and
business tables a dashboard can read directly.

### What was done
One Lakeflow pipeline, **`gold_pipeline`** (serverless, triggered), one SQL file
(`src/pipelines/gold/gold_star_schema.sql`), all **materialized views** (12).

| Kind | Tables |
|---|---|
| Dimensions | `dim_date` (2017, `date_key` = yyyymmdd), `dim_member` (SCD2 versions), `dim_product`, `dim_store`, `dim_campaign` |
| Fact | `fact_sales`: one product line in one basket |
| Business | `daily_sales_by_store`, `daily_sales_by_department`, `top_products`, `member_spend_by_income`, `member_lifetime_value`, `coupon_effectiveness` |

Design points:
- **Point-in-time join**: each sale joins to the member version valid at `transaction_ts`
  (`valid_from <= ts < valid_to`), so a member who moves keeps old sales in the old region.
- **Hash surrogate keys** (`xxhash64` of the natural key; for members, key + `valid_from`): stable across
  recomputes, which identity columns can't be in a materialized view.
- **`item_units`**: fuel and miscellaneous lines carry huge "quantities" (175 fuel lines ≈ 2M units in the sample),
  so `dim_product.is_non_merchandise` flags them and `item_units` is NULL for them; raw `quantity` is kept.
- **Explicit column lists**, so a new silver column (`payment_method`) reaches gold only by a deliberate change.
- Expectations on `fact_sales` (warn) count sales whose member, product or store isn't found.

### Problems and fixes
| Problem | Cause | Fix |
|---|---|---|
| `product_found` expectation failed for 1 sale | The source has sales lines (43 in Q1, all zero quantity and value) for 2 products missing from its product list | Added an **"Unknown" product row (key −1)**; unmatched sales point to it, so inner joins in reports don't lose them; the expectation still counts them |
| Fuel tops `top_products` | Fuel is genuinely high-value per line | Kept (ranking is by sales value, which is correct); units are protected by `item_units` |

### Result (Jan 1–7)

| Check | Result |
|---|---|
| fact_sales rows / silver transactions | 1,270 / 1,270 |
| Total sales, fact vs silver vs `daily_sales_by_store` | $3,853.06 everywhere |
| Sales on the unknown product | 1 |
| Sales joined to an **older** member version (point-in-time join at work) | 123 |
| Dimensions: date / member / product / store / campaign | 365 / 67 / 6,857 (incl. Unknown) / 95 / 24 |
| Business tables: by store / by department / top products / by income / lifetime value / coupons | 103 / 74 / 57 (ties) / 11 / 60 / 24 |

Checks: `src/sql/checks/gold_checks.sql`. Gold is not in `ops.v_load_audit`: materialized views are recomputed
on each update rather than loaded in batches; their refresh history is in the pipeline's event log.

### Where to see it
Jobs & Pipelines → `[dev …] gold_pipeline` (graph from silver to business tables) · Catalog → `retail_dev` →
`gold` → `fact_sales` → **Lineage** tab (traces back through silver and bronze to the landing files)

### Next
One end-to-end job `retail_e2e`: replay → bronze → silver → gold.

---

## End-to-end job `retail_e2e` (2026-12-04, early Phase 5)

### Goal
One click (or later, one trigger) moves the next N days of data from landing to gold.

### What was done
`resources/retail_e2e.job.yml` — six tasks wired with `depends_on`:

```
replay_next_days ──┬─> copy_into_reference ─────┐
                   ├─> autoloader_transactions ─┼─> silver_pipeline ─> gold_pipeline
                   └─> bronze_pipeline ─────────┘
```

- **Job parameter `days`** (default 7), passed to the replay notebook as `{{job.parameters.days}}`.
- The three bronze tasks run in parallel; silver waits for all three (fan-out / fan-in).
- `autoloader_transactions` keeps `max_retries: 2` for the schema-evolution restart.
- Pipeline tasks reference the pipelines by bundle variable (`${resources.pipelines.<name>.id}`), so the job
  always points at the deployed pipelines.
- `max_concurrent_runs: 1` so two runs can't release and load the same days at once.
- Not scheduled. First run on 2026-12-19 (see the case study below).

### Where to see it
Jobs & Pipelines → `[dev …] retail_e2e` → Tasks (the graph above)

### Next
Two incremental runs with `days = 7` (Jan 8–14, then Jan 15–21).

---

## Case study — weekly loads, a new source column, and a data correction (2026-12-19 to 2026-12-27)

### Goal
Show that the lakehouse behaves like a production system: new data flows through every layer without reprocessing old
files, a change in the source doesn't break it, and bad data can be corrected without disturbing anything else.

### The three runs
All three used the same job, `retail_e2e`; only the `days` parameter changed.

| | Start (week 1) | Run 1 | Run 2 | Run 3 |
|---|---|---|---|---|
| Date run | — | 2026-12-19 | 2026-12-27 | 2026-12-27 |
| Days released | Jan 1–7 | Jan 8–14 | Jan 15–21 | Jan 22 – Feb 18 |
| Duration | — | ~4.5 min | 4 min 20 s | 4 min 44 s |
| Bronze transactions | 1,282 | 2,327 | 3,486 | 8,483 |
| Duplicates removed in the run | 10 | 6 | 7 | 29 |
| Quarantined (total) | 3 | 7 | 10 | 24 |
| Silver transactions | 1,270 | 2,305 | 3,454 | 8,408 |
| Member versions (60 members) | 67 | 75 | 84 | 120 |
| Gold total sales | $3,853.06 | $7,495.71 | $11,133.05 | $27,687.04 |

- **Incremental:** Auto Loader and the streaming tables read only new files and rows; COPY INTO skipped the reference
  files it already had. Four times as many days (run 3) took only about 24 seconds longer than run 2.
- **Reconciled:** in every run, new bronze rows = new silver rows + quarantined rows + duplicates removed. The sales
  totals also match a separate calculation from the source sample to the cent.

### Schema evolution: `payment_method`
From Feb 15 the source sends a field that didn't exist before.

1. Auto Loader met the field and stopped after 29 s with
   `UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_RECORD_WITH_FILE_PATH`, after saving the new column to its schema location.
2. The job retried the task automatically. It succeeded in 18 s with the new column.
3. Only that task ran again. The other bronze tasks ran once, and silver and gold waited for the retry.
4. Silver picked the column up without a code change, because it selects every column except the bronze-only one.
5. Gold did **not** change, because it lists its columns. The column was then added to `fact_sales` on purpose:
   `coalesce(t.payment_method, 'Not recorded')`, with a warn rule (`payment_method_present`) for any sale from Feb 15 on
   that lacks a method. The rule had 0 failures.

So the raw layers accept change automatically, and the business layer changes only by decision.

### Problems and fixes
| Problem | Cause | Fix |
|---|---|---|
| A bad copy of a line could replace its good original in silver (a risk; it had not changed any result) | De-duplication compared good and bad copies together, before the bad ones were dropped | Added "passes the rules" to the de-duplication key, so good rows are compared only with good rows. Changing the key changes the stream's saved state, so `silver.transactions` needed a full refresh |
| 51 of 68 baskets (Feb 15–18) showed several payment methods | The data generator picked a method per line, not per basket | Derived the method from the basket id, then corrected the four loaded days (below) |

### Correcting data that was already loaded
Every row count and total was right, so no check had caught the mixed baskets. They were found by asking whether the
data made business sense.

| Step | What | Why this way |
|---|---|---|
| Source | Generator derives the method from the basket id | Future days are correct without further work |
| Landing | Moved the 4 old files to `raw_files/_archive/`, landed corrected files under a **new name** | Auto Loader skips a file path it has already loaded |
| Bronze | Deleted exactly the 745 affected rows (count checked first), then ran only the Auto Loader task | The other days, and their load history, stay untouched |
| Silver | Full refresh of `transactions` and `transactions_quarantine` only | A streaming table expects its source to only grow; a delete in bronze breaks the stream |
| Gold | Normal run | Materialized views follow silver |

Before anything was replaced, the corrected files were compared with the originals: only `payment_method` differed.

| Check | Before | After |
|---|---|---|
| Baskets with more than one method | 51 | **0** |
| Bronze / silver / quarantined rows | 8,483 / 8,408 / 24 | unchanged |
| Total sales | $27,687.04 | unchanged |

`src/sql/checks/gold_checks.sql` now includes the mixed-basket check.

**Trade-off:** after the full refresh, all silver transaction rows carry one `_processed_at`, so `ops.v_load_audit` shows
them as a single silver load. The bronze history is still per run, apart from the corrected days.

**Limit of the model:** real split payments (part card, part cash) would need a separate payments table with one row per
basket and method. The source has no payment data, so one method per basket is used.

### Where to see it
Jobs & Pipelines → `[dev …] retail_e2e` → Runs (run 3 shows the failed and the successful Auto Loader attempt) ·
`retail_dev.gold.fact_sales` · row counts per layer: `scripts/layer_counts.sql`

### Next
Phase 5 — Orchestration: file-arrival trigger and failure notifications.

---

## Phase 5 — Event-driven load (2026-12-27)

### Goal
Show how the load would start by itself when new files land, without letting a demo workspace use compute unattended.

### What was done
`resources/retail_on_arrival.job.yml` — a job with a **file-arrival trigger** on `raw_files/transactions/`, running the
three bronze loaders in parallel, then silver, then gold.

| Setting | Value | Why |
|---|---|---|
| `pause_status` | **PAUSED** | Deployed and visible, but never starts by itself |
| `wait_after_last_change_seconds` | 120 | Lets a whole delivery land before the load starts |
| `min_time_between_triggers_seconds` | 3600 | At most one automatic run per hour, which limits cost |
| `max_concurrent_runs` | 1 | Two loads never overlap |

**Why it is a separate job:** `retail_e2e` begins by releasing files into the landing volume. An arrival trigger on it
would start itself again and again. This job only loads what has already landed.

**The producer has its own job too.** `resources/daily_source_feed.job.yml` stands in for the store systems: a schedule
(daily, 06:00 Chicago time, also **PAUSED**) that delivers one day of files.

```
daily_source_feed ──> landing files ──> retail_on_arrival ──> bronze ─> silver ─> gold
  (schedule)                              (file arrival)
```

| Job | Starts by | Why |
|---|---|---|
| `daily_source_feed` (producer) | Schedule, paused | A source system exports at a fixed time |
| `retail_on_arrival` (consumer) | File arrival, paused | Never runs with nothing to load, and copes with late deliveries |
| `retail_e2e` | By hand | One-click demo of the whole flow |

A schedule on the consumer would also work for a feed that always arrives on time; the cost is an empty run when nothing
came, and a day's delay when files are late.

**Failure emails.** `retail_e2e`, `retail_on_arrival` and `daily_source_feed` email an address when a run fails. The setting is per
run, not per attempt, so the planned schema-evolution stop, which a retry fixes, sends nothing. The address is a bundle
variable (`alert_email`) with no default, kept in a local file that Git ignores.

### Result
Both jobs are deployed; Databricks reports the schedule and the trigger as `PAUSED`. Neither job has **been run**; the
notebooks and pipelines they use are the same ones `retail_e2e` runs. The failure email is configured but has not been
tested with a real failure.

### Where to see it
Jobs & Pipelines → `[dev …] daily_source_feed` and `[dev …] retail_on_arrival` → Job details → Schedules & Triggers

### Next
Phase 6 — Governance: grants, column masks for member contact details, row filters by region, tags.

---

## Phase 6 — Governance

### Step 1: one codebase for every environment

**Goal:** the same code must be able to run in dev and prod, so nothing may name one environment.

| Was hard-coded | Now |
|---|---|
| Catalog name in the bundle | `catalog` variable, set by each target; the landing path is built from it |
| Workspace address | Comes from the CLI profile |
| SQL warehouse id | Looked up by name |
| Catalog and path defaults in the notebooks | Empty; the job passes them, and a notebook stops with a clear message if they are missing |
| Catalog in every check query and in the audit view | Left out; `scripts/run_sql.ps1 -Catalog` sets it |

**Check:** the resolved job and pipeline settings were compared before and after: all 167 values are identical, and the
deploy reported 0 resources changed. The edited queries were then run and gave the
same results as before (8,408 sales rows, $27,687.04), and the audit view was recreated; it also works when queried from
another catalog. The edited notebooks have not been run yet; the next load will test them.

### Step 2: groups, column masks and row filter

**Status (2026-12-27): applied to `retail_dev` and tested in all three roles** (`src/sql/checks/access_tests.sql`).

| Group | Reads | Email and phone | Stores |
|---|---|---|---|
| `retail_engineers` | Whole catalog, raw data included | Masked in gold | All |
| `retail_analysts` | Gold only | Masked | All |
| `retail_pii_readers` | Nothing by itself; added on top of another group | Visible | – |
| `retail_managers_east`, `_west`, `_central`, `_south` | `daily_sales_by_store` and `dim_date` only | No access to member tables | Own region |

- `setup/01_access_functions.sql`: mask and filter functions. A pipeline can call functions but not create them.
- `setup/02_grants.sql`: which group reads what.
- `src/pipelines/gold/gold_star_schema.sql`: attaches the masks to `dim_member` and the filter to `daily_sales_by_store`.

**Why the filter is not on `dim_store`:** the pipeline reads `dim_store` to build `fact_sales`. A filter there could make
sales lose their store without any error. Only columns and tables that nothing else reads are protected.

**Problem: the account console refused the everyday login.** It is a personal Microsoft account, which Entra ID holds as
an external user (`#EXT#` in its user principal name). Fix: a separate
directory user, used only for account tasks and protected by multi-factor sign-in.

#### Users and groups
Created by hand, because groups belong to the Databricks account and not to one workspace:
- Seven account groups, named exactly as in the table above.
- A test user without any admin role, added to the workspace as a normal user and to `retail_analysts`.
- The project owner in `retail_engineers`; without that, `daily_sales_by_store` shows no rows.

#### Applied
1. Ran `setup/01_access_functions.sql`.
2. Deployed the bundle and ran the gold pipeline: 8,408 sales rows, $27,687.04, no sale without a member or store.
   All 120 member rows show masked contacts to an engineer who is not in `retail_pii_readers`.
3. Ran `setup/02_grants.sql` and read the grants back.

#### Tests, signed in as the test user

| Role | Contact details | Sales by region | Raw data (bronze) |
|---|---|---|---|
| `retail_analysts` | ✅ Masked | ✅ All 4 regions | ✅ Refused |
| Also in `retail_pii_readers` | ✅ Real values | Not rerun | ✅ Refused |
| `retail_managers_east` only | ✅ Refused | ✅ East only | ✅ Refused |

The same query returned four regions to an analyst and one to the East manager. Afterwards the test user was put back
to a plain analyst.

### Step 3: labels and audit

**Status (2026-12-27): labels added and audit run in `retail_dev`.**
- `setup/03_pii_tags.sql` tags email, phone and zip code with `pii` in bronze, silver and gold.
- `src/sql/checks/access_audit.sql` lists the tagged columns and their masks, the row filters, and each group's rights.
- All 34 tables and views already have a description.

**Audit result:** 9 labelled columns; email and phone in gold are masked, bronze and silver have no masks because only
engineers can read them. Zip code in gold is labelled but not masked, so analysts can see it. One row filter, on
`daily_sales_by_store`. Every group has exactly the rights listed in `setup/02_grants.sql`.

The account-wide audit log (`system.access`) is not used: reading it needs a grant from an account admin.

### Next
Phase 7 — Dashboard on gold.

---

## Phase 7 — Dashboard

**Goal:** one page that answers the everyday questions from gold: how much, where, what and how people pay.

### What was done
- `src/dashboards/retail_sales.lvdash.json`: the dashboard as code. Four headline numbers, sales per day, sales by region,
  department and payment method, the top 10 products, and filters for date and region.
- Three datasets, all at sales-line level with a date and a region, so both filters work on every chart.
- Table names carry no catalog; it is set when the dashboard is created (`dataset_catalog`, `dataset_schema`).

### Problems and fixes
| Problem | Fix |
|---|---|
| `dataset_catalog` in the request body was ignored with only a warning, so the charts would not have found their tables | It is a URL parameter. Sent it that way together with the dashboard content, then read it back from all three datasets |
| Fuel would lead the top products | Fuel and miscellaneous lines are left out of that chart only |

### Result
Published in dev and shared as view-only with `retail_analysts` and `retail_engineers`. Queries run with **each viewer's own access** (`embed_credentials: false`), so masks, filters and grants still apply. No scheduled refresh. Its queries were run first and match gold: $27,687.04, 844 baskets, 60 members,
$32.80 per basket. The page was then reviewed in the browser: headline numbers and all five charts are right, and choosing East changes total sales to $3,808.49.

### Next
Take screenshots for the README, add the dashboard to the bundle.

---

## Phase 9 — CI/CD with Azure DevOps

**Goal:** every change is checked automatically, and production changes only after a person approves.

### What was done
- `databricks.yml`: a `prod` target that uses the `retail_prod` catalog.
- `scripts/ci_checks.py`: files parse, every schedule and trigger is paused, nothing private is in the repo.
- `azure-pipelines.yml`: three stages, Check → Validate against prod → Deploy to prod.
- Azure DevOps reads this repo through its GitHub App, installed on this one repository only.
- The deploy signs in as a service principal through workload identity federation, so no password is stored.

| Event | Check | Validate against prod | Deploy to prod |
|---|---|---|---|
| Pull request | Runs | Skipped | Skipped |
| Merge to `main` | Runs | Runs | Waits for approval |

### Problems and fixes
| Problem | Fix |
|---|---|
| The first deploy failed: the service principal had no `USE CATALOG` on `retail_prod`. Validation had passed, because it checks the settings, not every permission | Gave it `ALL PRIVILEGES` on that one catalog, then reran only the failed stage |
| The failed run had already created 2 of the 8 resources | Nothing to clean up: the rerun kept those 2 and created the other 6 |

### Result (2026-12-28)
Pull request 1 passed (38 files, 0 problems). After the merge and approval, 3 pipelines and 5 jobs exist in production.
They have not been run, no data is loaded, and the schedule and file trigger are paused.

### Next
First production load.
