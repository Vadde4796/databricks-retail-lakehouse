-- Gold: star schema for analytics, built from silver as materialized views.
-- ${source_catalog} comes from the pipeline configuration; tables without a catalog prefix
-- (dim_member, fact_sales, ...) are the ones defined in this file, in the gold schema.
--
--                    dim_date
--                       │
--   dim_member ── fact_sales ── dim_product        dim_campaign (campaign analysis)
--                       │
--                   dim_store
--
-- Surrogate keys (*_sk) are hashes of the natural key: the same input always gives the same key, so
-- they stay stable when a materialized view is recomputed. dim_member hashes household_id + valid_from,
-- because SCD Type 2 gives one household several rows (one per version).
-- Columns are listed explicitly: a new silver column reaches gold only on purpose. payment_method, which
-- the source started sending on 2017-02-15, was added to fact_sales this way.
--
-- Access rules (functions in setup/01_access_functions.sql, grants in setup/02_grants.sql):
--   dim_member.email, phone  column masks: real values only for retail_pii_readers
--   daily_sales_by_store     row filter: regional managers see only their region
-- Only columns and tables that nothing else here reads are protected, so gold is never built from hidden data.


-- ── Dimensions ─────────────────────────────────────────────────────────────────────────────────

CREATE OR REFRESH MATERIALIZED VIEW dim_date
COMMENT 'Calendar for 2017, one row per day; date_key = yyyymmdd'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
  d                                        AS calendar_date,
  date_format(d, 'EEEE')                   AS day_of_week,
  dayofweek(d) IN (1, 7)                   AS is_weekend,
  weekofyear(d)                            AS week_of_year,
  month(d)                                 AS month,
  date_format(d, 'MMMM')                   AS month_name,
  quarter(d)                               AS quarter,
  year(d)                                  AS year
FROM (SELECT explode(sequence(DATE'2017-01-01', DATE'2017-12-31', INTERVAL 1 DAY)) AS d);

CREATE OR REFRESH MATERIALIZED VIEW dim_member (
  member_sk         BIGINT,
  household_id      STRING,
  age_band          STRING,
  income_band       STRING,
  home_ownership    STRING,
  marital_status    STRING,
  household_size    STRING,
  household_comp    STRING,
  kids_count        STRING,
  home_store_id     STRING,
  region            STRING,
  city              STRING,
  state             STRING,
  zip_code          STRING,
  email             STRING MASK ${source_catalog}.ops.mask_email,
  phone             STRING MASK ${source_catalog}.ops.mask_phone,
  membership_tier   STRING,
  membership_status STRING,
  member_since      DATE,
  valid_from        TIMESTAMP,
  valid_to          TIMESTAMP,
  is_current        BOOLEAN,
  CONSTRAINT valid_from_present EXPECT (valid_from IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Member versions (SCD Type 2): a sale joins to the version valid at its timestamp. Email and phone are masked.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  xxhash64(household_id, __START_AT) AS member_sk,
  household_id,
  age                                AS age_band,
  income                             AS income_band,
  home_ownership,
  marital_status,
  household_size,
  household_comp,
  kids_count,
  home_store_id,
  region,
  city,
  state,
  zip_code,
  email,
  phone,
  membership_tier,
  membership_status,
  member_since,
  __START_AT                         AS valid_from,
  __END_AT                           AS valid_to,          -- NULL = still valid
  __END_AT IS NULL                   AS is_current
FROM ${source_catalog}.silver.members;

CREATE OR REFRESH MATERIALIZED VIEW dim_product
COMMENT 'One row per product. is_non_merchandise marks fuel and miscellaneous lines, whose quantity is not an item count.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  xxhash64(product_id)                          AS product_sk,
  product_id,
  manufacturer_id,
  department,
  brand,
  product_category,
  product_type,
  package_size,
  department IN ('FUEL', 'MISCELLANEOUS')       AS is_non_merchandise
FROM ${source_catalog}.silver.products
UNION ALL
-- "Unknown" row: the source has a few sales lines (all zero value) whose product is missing from its
-- product list. They point here instead of dropping out of every report that joins to products.
SELECT -1, 'UNKNOWN', NULL, 'UNKNOWN', NULL, NULL, NULL, NULL, false;

CREATE OR REFRESH MATERIALIZED VIEW dim_store
COMMENT 'One row per store, with region for row-level security'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  xxhash64(store_id) AS store_sk,
  store_id,
  store_name,
  store_format,
  region,
  city,
  state,
  open_date
FROM ${source_catalog}.silver.stores;

CREATE OR REFRESH MATERIALIZED VIEW dim_campaign
COMMENT 'One row per marketing campaign'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  campaign_id,
  campaign_type,
  start_date,
  end_date,
  datediff(end_date, start_date) + 1 AS duration_days
FROM ${source_catalog}.silver.campaign_descriptions;


-- ── Fact ───────────────────────────────────────────────────────────────────────────────────────
-- Grain: one product line in one basket. Every key should find its dimension row; the expectations
-- count (warn) any that don't. A product missing from the product list gets the "Unknown" key -1.
-- payment_method is 'Not recorded' for sales before 2017-02-15, when the source had no such field;
-- payment_method_present counts (warns about) any sale from that date on that still lacks one.

CREATE OR REFRESH MATERIALIZED VIEW fact_sales (
  CONSTRAINT member_found           EXPECT (member_sk IS NOT NULL),
  CONSTRAINT product_found          EXPECT (product_sk <> -1),
  CONSTRAINT store_found            EXPECT (store_sk IS NOT NULL),
  CONSTRAINT payment_method_present EXPECT (date_key < 20170215 OR payment_method <> 'Not recorded')
)
COMMENT 'Sales lines: one product in one basket, keyed to the member version, product, store and date'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  t.basket_id,
  m.member_sk,
  coalesce(p.product_sk, -1)                                          AS product_sk,
  s.store_sk,
  CAST(date_format(t.transaction_timestamp, 'yyyyMMdd') AS INT)       AS date_key,
  t.transaction_timestamp                                             AS transaction_ts,
  t.quantity,
  CASE WHEN p.is_non_merchandise THEN NULL ELSE t.quantity END        AS item_units,   -- fuel quantity is not items
  t.sales_value,
  t.retail_disc,
  t.coupon_disc,
  t.coupon_match_disc,
  t.retail_disc + t.coupon_disc + t.coupon_match_disc                 AS total_discount,
  coalesce(t.payment_method, 'Not recorded')                          AS payment_method
FROM ${source_catalog}.silver.transactions t
LEFT JOIN dim_product p ON p.product_id = t.product_id
LEFT JOIN dim_store   s ON s.store_id   = t.store_id
-- Point-in-time join: the member version that was valid when the purchase happened.
LEFT JOIN dim_member  m ON m.household_id = t.household_id
                       AND t.transaction_timestamp >= m.valid_from
                       AND (m.valid_to IS NULL OR t.transaction_timestamp < m.valid_to);


-- ── Business tables ────────────────────────────────────────────────────────────────────────────

CREATE OR REFRESH MATERIALIZED VIEW daily_sales_by_store
COMMENT 'Sales per store per day. Regional managers see only their own region.'
TBLPROPERTIES ('quality' = 'gold')
WITH ROW FILTER ${source_catalog}.ops.can_see_region ON (region)
AS SELECT
  d.calendar_date,
  s.store_id,
  s.store_name,
  s.region,
  s.store_format,
  count(DISTINCT f.basket_id)        AS baskets,
  count(DISTINCT m.household_id)     AS members,
  sum(f.item_units)                  AS item_units,
  round(sum(f.sales_value), 2)       AS sales,
  round(sum(f.total_discount), 2)    AS discounts
FROM fact_sales f
JOIN dim_date   d ON d.date_key  = f.date_key
JOIN dim_store  s ON s.store_sk  = f.store_sk
JOIN dim_member m ON m.member_sk = f.member_sk
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW daily_sales_by_department
COMMENT 'Sales per product department per day'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  d.calendar_date,
  p.department,
  count(*)                           AS sales_lines,
  count(DISTINCT f.basket_id)        AS baskets,
  sum(f.item_units)                  AS item_units,
  round(sum(f.sales_value), 2)       AS sales,
  round(sum(f.total_discount), 2)    AS discounts
FROM fact_sales f
JOIN dim_date    d ON d.date_key   = f.date_key
JOIN dim_product p ON p.product_sk = f.product_sk
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW top_products
COMMENT 'Top 50 products by sales value'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT * FROM (
  SELECT
    dense_rank() OVER (ORDER BY sum(f.sales_value) DESC) AS sales_rank,
    p.product_id,
    p.department,
    p.brand,
    p.product_category,
    p.product_type,
    count(DISTINCT f.basket_id)      AS baskets,
    sum(f.item_units)                AS item_units,
    round(sum(f.sales_value), 2)     AS sales
  FROM fact_sales f
  JOIN dim_product p ON p.product_sk = f.product_sk
  GROUP BY ALL
)
WHERE sales_rank <= 50;

CREATE OR REFRESH MATERIALIZED VIEW member_spend_by_income
COMMENT 'Spend per income band (band of the member version at the time of purchase)'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  m.income_band,
  count(DISTINCT m.household_id)                                       AS members,
  count(DISTINCT f.basket_id)                                          AS baskets,
  round(sum(f.sales_value), 2)                                         AS sales,
  round(sum(f.sales_value) / count(DISTINCT f.basket_id), 2)           AS avg_basket_value,
  round(sum(f.sales_value) / count(DISTINCT m.household_id), 2)        AS sales_per_member
FROM fact_sales f
JOIN dim_member m ON m.member_sk = f.member_sk
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW member_lifetime_value
COMMENT 'Per member: spend and visits to date, with current tier and status'
TBLPROPERTIES ('quality' = 'gold')
AS WITH spend AS (
  SELECT
    m.household_id,
    min(f.transaction_ts)            AS first_purchase_ts,
    max(f.transaction_ts)            AS last_purchase_ts,
    count(DISTINCT f.basket_id)      AS baskets,
    round(sum(f.sales_value), 2)     AS lifetime_sales
  FROM fact_sales f
  JOIN dim_member m ON m.member_sk = f.member_sk
  GROUP BY m.household_id
)
SELECT
  c.household_id,
  c.membership_tier,
  c.membership_status,
  c.region,
  c.income_band,
  c.member_since,
  s.first_purchase_ts,
  s.last_purchase_ts,
  coalesce(s.baskets, 0)                                   AS baskets,
  coalesce(s.lifetime_sales, 0)                            AS lifetime_sales,
  round(s.lifetime_sales / s.baskets, 2)                   AS avg_basket_value
FROM dim_member c
LEFT JOIN spend s ON s.household_id = c.household_id
WHERE c.is_current;

CREATE OR REFRESH MATERIALIZED VIEW coupon_effectiveness
COMMENT 'Per campaign: households targeted, households that redeemed a coupon, and the redemption rate'
TBLPROPERTIES ('quality' = 'gold')
AS WITH targeted AS (
  SELECT campaign_id, count(*) AS targeted_households
  FROM ${source_catalog}.silver.campaigns
  GROUP BY campaign_id
), redeemed AS (
  SELECT campaign_id, count(*) AS redemptions, count(DISTINCT household_id) AS redeeming_households
  FROM ${source_catalog}.silver.coupon_redemptions
  GROUP BY campaign_id
)
SELECT
  c.campaign_id,
  c.campaign_type,
  c.start_date,
  c.end_date,
  coalesce(t.targeted_households, 0)                                          AS targeted_households,
  coalesce(r.redeeming_households, 0)                                         AS redeeming_households,
  coalesce(r.redemptions, 0)                                                  AS redemptions,
  round(coalesce(r.redeeming_households, 0) / nullif(t.targeted_households, 0), 3) AS redemption_rate
FROM dim_campaign c
LEFT JOIN targeted t ON t.campaign_id = c.campaign_id
LEFT JOIN redeemed r ON r.campaign_id = c.campaign_id;
