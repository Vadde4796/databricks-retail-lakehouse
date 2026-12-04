-- ops.v_load_audit: everything loaded into bronze, one row per table per load, in one place.
--
-- Works from the two lineage columns every bronze row carries:
--   _ingested_at  -> when the row was loaded (same value for all rows of one load)
--   _source_file  -> which landing file it came from
-- So no extra logging code is needed: the view always reflects what is really in the tables.
-- Silver and gold will be added here as they are built.

CREATE OR REPLACE VIEW retail_dev.ops.v_load_audit
COMMENT 'One row per bronze table per load: method, load time, rows, files and the business dates covered'
AS
WITH loaded AS (
  SELECT 'transactions'          AS table_name, 'Auto Loader'     AS load_method, _ingested_at, _source_file, CAST(transaction_timestamp AS DATE) AS data_date FROM retail_dev.bronze.transactions
  UNION ALL
  SELECT 'inventory',             'Streaming table', _ingested_at, _source_file, CAST(snapshot_date AS DATE)    FROM retail_dev.bronze.inventory
  UNION ALL
  SELECT 'members_changes',       'Streaming table', _ingested_at, _source_file, CAST(change_ts AS DATE)        FROM retail_dev.bronze.members_changes
  UNION ALL
  SELECT 'coupon_redemptions',    'Streaming table', _ingested_at, _source_file, CAST(redemption_date AS DATE)  FROM retail_dev.bronze.coupon_redemptions
  UNION ALL
  SELECT 'promotions',            'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.promotions
  UNION ALL
  SELECT 'campaigns',             'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.campaigns
  UNION ALL
  SELECT 'coupons',               'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.coupons
  UNION ALL
  SELECT 'stores',                'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.stores
  UNION ALL
  SELECT 'products',              'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.products
  UNION ALL
  SELECT 'campaign_descriptions', 'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.campaign_descriptions
)
SELECT
  date_trunc('MINUTE', _ingested_at)  AS load_time,        -- one load = one job run
  'bronze'                            AS layer,
  table_name,
  load_method,
  count(*)                            AS rows_loaded,
  count(DISTINCT _source_file)        AS files_loaded,
  min(data_date)                      AS first_data_date,
  max(data_date)                      AS last_data_date
FROM loaded
GROUP BY ALL
ORDER BY load_time, table_name;
