# Retail Lakehouse on Azure Databricks

An end-to-end data engineering project for a warehouse-club retailer. Daily sales files land in cloud storage, flow
through bronze, silver and gold layers, and end in a star schema and a dashboard, with data-quality rules, member history
and access control along the way.

**Stack:** Azure Databricks (serverless) · Unity Catalog · Lakeflow pipelines and Jobs · Auto Loader · Delta Lake ·
SQL and PySpark · Databricks Asset Bundles · AI/BI dashboards ·
Azure DevOps

## Architecture

```mermaid
flowchart LR
  SRC["Source simulator<br/>one day of files at a time"] --> L[("Landing<br/>Unity Catalog volume")]
  L -->|"COPY INTO"| B1["Reference tables<br/>stores, products, campaigns"]
  L -->|"Auto Loader"| B2["Transactions<br/>new columns added automatically"]
  L -->|"Streaming tables"| B3["Members, inventory,<br/>promotions, coupons"]
  subgraph Bronze
    B1
    B2
    B3
  end
  subgraph Silver
    S1["Typed, deduplicated,<br/>validated tables"]
    S2["Member history<br/>SCD Type 2"]
    Q["Quarantine<br/>bad rows with reasons"]
  end
  B1 --> S1
  B2 --> S1
  B3 --> S1
  B2 --> Q
  B3 --> S2
  subgraph Gold
    G1["Star schema"]
    G2["Business tables"]
  end
  S1 --> G1
  S2 --> G1
  G1 --> G2
  G1 --> D["Dashboard"]
```

## What it demonstrates

| Area | How |
|---|---|
| Ingestion | Three methods, each where it fits: COPY INTO for reference snapshots, Auto Loader for daily JSON, streaming tables for the other feeds |
| Schema evolution | A new `payment_method` column appears in the source mid-way; Auto Loader stops, retries and carries on with the new column |
| Data quality | Expectations that warn, drop or fail; bad rows are kept in a quarantine table with the rule they broke |
| History | SCD Type 2 for members, with each sale joined to the member's details *at the time of purchase* |
| Modelling | Star schema with hash surrogate keys and an "Unknown" row for orphan keys |
| Orchestration | Parameterised job with parallel tasks, retries and failure emails; a scheduled producer and a file-arrival consumer |
| Governance | Group-based grants, column masks on contact details, a row filter by region, PII tags and an access audit |
| CI/CD | Automatic checks on every pull request; deployment to production only after a manual approval |
| Engineering | Pipelines, jobs and access rules kept as code, with no workspace address or credentials in the repo |

## Results

Seven weeks of data (Jan 1 – Feb 18, 2017), loaded in one initial and three incremental runs:

| Check | Result |
|---|---|
| Transactions received in bronze | 8,483 |
| Duplicates removed | 51 |
| Rows quarantined | 24 |
| Transactions in silver and in gold | 8,408 = 8,408 |
| Sales total in silver, gold and the daily report | $27,687.04 in all three |
| Member versions for 60 members | 120 |
| End-to-end job run | under 5 minutes |

Row counts are kept small on purpose, to limit cost. The design is incremental, so each run processes only new files.

## Data model

```mermaid
erDiagram
  DIM_MEMBER ||--o{ FACT_SALES : "who (version at purchase)"
  DIM_PRODUCT ||--o{ FACT_SALES : what
  DIM_STORE ||--o{ FACT_SALES : where
  DIM_DATE ||--o{ FACT_SALES : when
```

One row in `fact_sales` is one product line in one basket. Six business tables sit on top, such as daily sales by store
and member lifetime value. Columns, source entities and design decisions: [docs/DATA_MODEL.md](docs/DATA_MODEL.md).

## Problems solved along the way

The full story, phase by phase: [docs/BUILD_LOG.md](docs/BUILD_LOG.md).

- **Fuel looked like the best-selling item.** The source records fuel in very large quantities: 175 fuel lines added up
  to about 2 million "units". Gold keeps the raw quantity and adds `item_units`, which leaves fuel out.
- **Some sales pointed to products that don't exist.** An inner join would have dropped them without warning. They now
  point to an "Unknown" product, and an expectation counts them.
- **A bad copy could replace a good row.** Removing duplicates before checking quality meant a corrupted copy could win.
  Valid and invalid copies are now compared separately.
- **One basket had several payment methods.** The simulator assigned the method per line instead of per basket. The
  affected files were archived and corrected, and only those days were reloaded.
- **The first production deploy failed after validation had passed.** Validation checks the settings, not every
  permission, and the deployment identity had no access to the production catalog. It was given access to that one
  catalog, and only the failed stage was rerun: it kept the two jobs already created and added the other six resources.
- **A row filter could have damaged the sales table.** The pipeline reads the store dimension to build `fact_sales`, so a
  filter there might hide rows from the pipeline itself. The filter sits on a final report table that nothing else reads.

## Who sees what

| Group | Reads | Email and phone | Stores |
|---|---|---|---|
| Engineers | Whole catalog | Masked in gold | All |
| Analysts | Gold only | Masked | All |
| PII readers (added to another group) | – | Visible | – |
| Regional managers | Daily store sales only | No access | Own region |

Tested by signing in as a separate user as an analyst, a PII reader and the East manager. The dashboard runs with each viewer's own permissions, so the same
rules apply there.

## Orchestration

| Job | Starts by | Purpose |
|---|---|---|
| `retail_e2e` | Hand | Releases the next days of files, then runs bronze, silver and gold |
| `daily_source_feed` | Schedule (paused) | Stands in for the source system: one day of files each morning |
| `retail_on_arrival` | File arrival (paused) | Loads whatever has landed |

The schedule and the trigger are deployed but paused, so the demo workspace costs nothing when idle.

## CI/CD

```mermaid
flowchart LR
  PR["Pull request"] --> C1["Check"]
  C1 --> M["Merge to main"]
  M --> C2["Check"]
  C2 --> V["Validate<br/>against prod"]
  V --> A{"Manual<br/>approval"}
  A --> P["Deploy<br/>to prod"]
```

Azure DevOps reads this repo and runs [azure-pipelines.yml](azure-pipelines.yml):

- **Check:** files parse, every schedule and trigger is paused, and no secrets, email addresses or workspace addresses
  are in the repo ([scripts/ci_checks.py](scripts/ci_checks.py)). It needs no sign-in, so it is safe for pull requests.
- **Validate:** checks the bundle against the production workspace without changing anything.
- **Deploy:** waits for an approval, then creates or updates the pipelines and jobs. It does not run them.

The deployment signs in as a service principal through workload identity federation, so no password or token is stored.
Development and production use separate workspaces and catalogs. Production has been deployed but not loaded yet; the
results above come from development.

## Repository layout

```
databricks.yml       bundle settings and targets (dev, prod)
azure-pipelines.yml  checks, validation and deployment
resources/           pipelines and jobs
src/notebooks/       source simulator, COPY INTO and Auto Loader
src/pipelines/       bronze, silver and gold pipeline code
src/sql/             data-quality checks, access tests, load audit view
src/dashboards/      dashboard definition
setup/               catalog, access functions, grants, PII tags
scripts/             data sampling, CI checks and a small SQL runner
docs/                data model and build log
```

## Run it yourself

You need an Azure Databricks workspace with Unity Catalog and serverless compute, the Databricks CLI, and Python.

1. **Connect:** create a CLI profile named `azure-retail`, or change the name in `databricks.yml`.
2. **Create the catalog** and run `setup/00_create_catalog.sql`.
3. **Prepare the data:** download the Complete Journey files into `data/raw`, run `python scripts/sample_data.py`, and
   upload `data/sample` to `/Volumes/retail_dev/landing/raw_files/_seed`.
4. **Create the access groups** named in `setup/02_grants.sql`, with yourself in `retail_engineers`, then run
   `setup/01_access_functions.sql`.
5. **Deploy and load:**
   ```
   databricks bundle deploy --var="alert_email=you@example.com"
   databricks bundle run phase1_landing_data --var="alert_email=you@example.com"
   databricks bundle run retail_e2e --var="alert_email=you@example.com"
   ```
6. **Apply access:** run `setup/02_grants.sql` and `setup/03_pii_tags.sql`.

The SQL files can be run with `scripts/run_sql.ps1 -File <path>` or pasted into the SQL editor.

## Next

- First production load
- Dashboard deployed with the bundle

## Data credit

Sales, products, demographics and campaigns come from dunnhumby's *The Complete Journey*, through the `completejourney`
R package. Stores, inventory, contact details, membership data, payment methods and data errors are generated, so no real
personal details are included.
