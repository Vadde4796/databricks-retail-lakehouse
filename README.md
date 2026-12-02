# Retail Lakehouse on Databricks

End-to-end data-engineering portfolio project: a warehouse-club retailer built on Azure Databricks
with a medallion architecture (landing → bronze → silver → gold), Unity Catalog governance,
Lakeflow pipelines and Jobs.

Data: dunnhumby **The Complete Journey** (loyalty-card retail data), sampled to 10k–20k records,
plus generated stores, inventory and member changes.

See [docs/BUILD_LOG.md](docs/BUILD_LOG.md) for what was built in each phase, problems hit, and results.
The source entities and the gold star schema are diagrammed in [docs/DATA_MODEL.md](docs/DATA_MODEL.md).

## Project layout

```
databricks.yml        bundle config (workspace, variables)
resources/            pipelines, jobs, dashboards (added per phase)
src/notebooks/        ingestion and generator notebooks
src/pipelines/        Lakeflow pipeline SQL / Python
setup/                one-time Unity Catalog setup
```

## Run

```powershell
databricks bundle validate -p azure-retail
databricks bundle deploy -p azure-retail
```
