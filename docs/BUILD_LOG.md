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
- Not scheduled. Deployed only, not run yet.

### Where to see it
Jobs & Pipelines → `[dev …] retail_e2e` → Tasks (the graph above)

### Next
Two incremental runs with `days = 7` (Jan 8–14, then Jan 15–21).
