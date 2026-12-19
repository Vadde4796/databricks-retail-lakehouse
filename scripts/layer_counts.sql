-- Row counts and business-date range per table, bronze -> silver -> gold.
-- Run before and after an end-to-end run to compare:  .\scripts\run_sql.ps1 -File scripts\layer_counts.sql
SELECT * FROM (
            SELECT 1 AS ord, 'bronze' AS layer, 'transactions' AS table_name, count(*) AS row_count, min(CAST(transaction_timestamp AS DATE)) AS first_date, max(CAST(transaction_timestamp AS DATE)) AS last_date, CAST(NULL AS STRING) AS note FROM retail_dev.bronze.transactions
  UNION ALL SELECT 2,  'bronze', 'inventory',             count(*), min(CAST(snapshot_date AS DATE)),   max(CAST(snapshot_date AS DATE)),   NULL FROM retail_dev.bronze.inventory
  UNION ALL SELECT 3,  'bronze', 'members_changes',       count(*), min(CAST(change_ts AS DATE)),       max(CAST(change_ts AS DATE)),       concat(count_if(operation = 'UPDATE'), ' updates') FROM retail_dev.bronze.members_changes
  UNION ALL SELECT 4,  'bronze', 'coupon_redemptions',    count(*), min(CAST(redemption_date AS DATE)), max(CAST(redemption_date AS DATE)), NULL FROM retail_dev.bronze.coupon_redemptions
  UNION ALL SELECT 5,  'bronze', 'promotions',            count(*), NULL, NULL, concat('weeks ', min(week), '-', max(week)) FROM retail_dev.bronze.promotions
  UNION ALL SELECT 6,  'bronze', 'stores',                count(*), NULL, NULL, NULL FROM retail_dev.bronze.stores
  UNION ALL SELECT 7,  'bronze', 'products',              count(*), NULL, NULL, NULL FROM retail_dev.bronze.products
  UNION ALL SELECT 8,  'bronze', 'campaign_descriptions', count(*), NULL, NULL, NULL FROM retail_dev.bronze.campaign_descriptions
  UNION ALL SELECT 9,  'bronze', 'campaigns',             count(*), NULL, NULL, NULL FROM retail_dev.bronze.campaigns
  UNION ALL SELECT 10, 'bronze', 'coupons',               count(*), NULL, NULL, NULL FROM retail_dev.bronze.coupons
  UNION ALL SELECT 11, 'silver', 'transactions',          count(*), min(CAST(transaction_timestamp AS DATE)), max(CAST(transaction_timestamp AS DATE)),
                       concat(count(*) - count(DISTINCT basket_id, product_id), ' duplicate keys') FROM retail_dev.silver.transactions
  UNION ALL SELECT 12, 'silver', 'transactions_quarantine', count(*), min(CAST(transaction_timestamp AS DATE)), max(CAST(transaction_timestamp AS DATE)), NULL FROM retail_dev.silver.transactions_quarantine
  UNION ALL SELECT 13, 'silver', 'members',               count(*), NULL, NULL,
                       concat(count_if(__END_AT IS NULL), ' current / ', count_if(__END_AT IS NOT NULL), ' closed versions') FROM retail_dev.silver.members
  UNION ALL SELECT 14, 'silver', 'inventory',             count(*), min(snapshot_date), max(snapshot_date), NULL FROM retail_dev.silver.inventory
  UNION ALL SELECT 15, 'silver', 'coupon_redemptions',    count(*), min(redemption_date), max(redemption_date), NULL FROM retail_dev.silver.coupon_redemptions
  UNION ALL SELECT 16, 'silver', 'promotions',            count(*), NULL, NULL, NULL FROM retail_dev.silver.promotions
  UNION ALL SELECT 17, 'gold',   'fact_sales',            count(*), min(CAST(transaction_ts AS DATE)), max(CAST(transaction_ts AS DATE)),
                       concat('sales $', CAST(round(sum(sales_value), 2) AS STRING), ', ', count_if(member_sk IS NULL), ' without member') FROM retail_dev.gold.fact_sales
  UNION ALL SELECT 18, 'gold',   'dim_member',            count(*), NULL, NULL, NULL FROM retail_dev.gold.dim_member
  UNION ALL SELECT 19, 'gold',   'daily_sales_by_store',  count(*), NULL, NULL, NULL FROM retail_dev.gold.daily_sales_by_store
  UNION ALL SELECT 20, 'gold',   'coupon_effectiveness',  count(*), NULL, NULL, NULL FROM retail_dev.gold.coupon_effectiveness
)
ORDER BY ord
