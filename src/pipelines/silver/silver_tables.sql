-- Silver: cleaned, typed tables built from bronze. Runs in the silver pipeline together with
-- silver_transactions.py. ${source_catalog} comes from the pipeline configuration.
--
--   Kind of table             Why                                             Tables
--   AUTO CDC, SCD Type 2      keep every version of a member                  members
--   Streaming table           append-only daily feeds; only new rows per run  inventory, promotions, coupon_redemptions
--   Materialized view         small reference snapshots; latest version       stores, products, campaign_descriptions,
--                                                                             campaigns, coupons


-- ── Members: full history (SCD Type 2) ─────────────────────────────────────────────────────────
-- bronze.members_changes is a change feed: one INSERT per member on 2016-12-31, then UPDATE rows for
-- moves, tier changes and cancellations. AUTO CDC turns it into one row per member *version* with
-- __START_AT / __END_AT; the current version has __END_AT = NULL.

CREATE OR REFRESH STREAMING TABLE members
  COMMENT 'Member history (SCD Type 2): one row per version; __END_AT IS NULL marks the current one'
  TBLPROPERTIES ('quality' = 'silver');

CREATE FLOW members_scd2 AS AUTO CDC INTO members
FROM STREAM(${source_catalog}.bronze.members_changes)
KEYS (household_id)
SEQUENCE BY change_ts
COLUMNS * EXCEPT (operation, _rescued_data, _source_file, _ingested_at)
STORED AS SCD TYPE 2;


-- ── Daily feeds: streaming tables (incremental) ────────────────────────────────────────────────

CREATE OR REFRESH STREAMING TABLE inventory (
  CONSTRAINT keys_present       EXPECT (store_id IS NOT NULL AND product_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT stock_not_negative EXPECT (on_hand_qty >= 0 AND on_order_qty >= 0)
)
COMMENT 'Daily stock snapshot per store and product'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  store_id,
  product_id,
  CAST(snapshot_date AS DATE) AS snapshot_date,     -- arrives as text in the JSON files
  on_hand_qty,
  on_order_qty,
  units_sold,
  _source_file,
  _ingested_at,
  current_timestamp()         AS _processed_at
FROM STREAM(${source_catalog}.bronze.inventory);

CREATE OR REFRESH STREAMING TABLE promotions (
  CONSTRAINT keys_present EXPECT (store_id IS NOT NULL AND product_id IS NOT NULL AND week IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'In-store display and mailer placement per product, store and week'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  store_id,
  product_id,
  week,
  display_location,
  mailer_location,
  _source_file,
  _ingested_at,
  current_timestamp() AS _processed_at
FROM STREAM(${source_catalog}.bronze.promotions);

CREATE OR REFRESH STREAMING TABLE coupon_redemptions (
  CONSTRAINT keys_present EXPECT (household_id IS NOT NULL AND coupon_upc IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Coupons redeemed by members'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  household_id,
  coupon_upc,
  campaign_id,
  redemption_date,
  _source_file,
  _ingested_at,
  current_timestamp() AS _processed_at
FROM STREAM(${source_catalog}.bronze.coupon_redemptions);


-- ── Reference data: materialized views (latest version per key) ────────────────────────────────
-- COPY INTO appends a whole new snapshot whenever a new file lands, so keep only the newest
-- version of each key. Small tables, so recomputing them is cheap.

CREATE OR REFRESH MATERIALIZED VIEW stores
COMMENT 'One row per store (latest snapshot)'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  CAST(store_id AS STRING) AS store_id,             -- INT in bronze; STRING everywhere else
  store_name, store_format, region, city, state, open_date,
  _source_file, _ingested_at
FROM ${source_catalog}.bronze.stores
QUALIFY row_number() OVER (PARTITION BY store_id ORDER BY _ingested_at DESC) = 1;

CREATE OR REFRESH MATERIALIZED VIEW products
COMMENT 'One row per product (latest snapshot)'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  product_id, manufacturer_id, department, brand, product_category, product_type, package_size,
  _source_file, _ingested_at
FROM ${source_catalog}.bronze.products
QUALIFY row_number() OVER (PARTITION BY product_id ORDER BY _ingested_at DESC) = 1;

CREATE OR REFRESH MATERIALIZED VIEW campaign_descriptions
COMMENT 'One row per campaign: type and run dates (latest snapshot)'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT
  CAST(campaign_id AS STRING) AS campaign_id,       -- INT in bronze; STRING everywhere else
  campaign_type, start_date, end_date,
  _source_file, _ingested_at
FROM ${source_catalog}.bronze.campaign_descriptions
QUALIFY row_number() OVER (PARTITION BY campaign_id ORDER BY _ingested_at DESC) = 1;

CREATE OR REFRESH MATERIALIZED VIEW campaigns
COMMENT 'Which households each campaign targeted (one row per pair)'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT DISTINCT campaign_id, household_id
FROM ${source_catalog}.bronze.campaigns;

CREATE OR REFRESH MATERIALIZED VIEW coupons
COMMENT 'Which products each coupon covers (one row per coupon, product and campaign)'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT DISTINCT coupon_upc, product_id, campaign_id
FROM ${source_catalog}.bronze.coupons;
