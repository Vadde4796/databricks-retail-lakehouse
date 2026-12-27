-- Phase 0, step 5: Unity Catalog structure for the Retail Lakehouse.
-- Kept here so the setup is documented and repeatable. For another environment, change the catalog name in
-- the two statements marked (*); everything after them uses it.
-- Uses the workspace's default managed storage (no external location needed).
-- NOTE: with Default Storage, the catalog itself must be created in the UI
-- (Catalog → + → Create catalog → Default Storage). The CLI/API refuses without a storage location.

CREATE CATALOG IF NOT EXISTS retail_dev      -- (*)
  COMMENT 'Retail Lakehouse portfolio project (dev): dunnhumby Complete Journey + generated data';

USE CATALOG retail_dev;                       -- (*)

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw files as they arrive (volumes only)';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Raw tables, as received, plus source file and load time';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Cleaned, typed, deduplicated tables; member history (SCD2)';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Star schema and business tables';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Data-quality results, quarantined rows, audit queries';

CREATE VOLUME IF NOT EXISTS landing.raw_files
  COMMENT 'Landing zone: one folder per source (transactions, products, demographics, ...)';

-- Phase 2: streaming checkpoints and Auto Loader schema tracking
CREATE VOLUME IF NOT EXISTS ops.checkpoints
  COMMENT 'Streaming checkpoints and Auto Loader schema tracking';
