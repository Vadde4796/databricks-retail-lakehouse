-- ops.v_load_audit: everything loaded into bronze and silver, one row per table per load, in one place.
--
-- Works from the lineage columns the rows carry:
--   _ingested_at  -> when the row was loaded into bronze (same value for all rows of one load)
--   _processed_at -> when the row was written to silver (same value for all rows of one pipeline update)
--   _source_file  -> which landing file it came from (carried through to silver)
-- So no extra logging code is needed: the view always reflects what is really in the tables.
-- Silver lists only its incremental (streaming) tables; materialized views are rebuilt each run and
-- members is AUTO CDC history (see silver.members). Gold will be added when it is built.

CREATE OR REPLACE VIEW retail_dev.ops.v_load_audit
COMMENT 'One row per bronze/silver table per load: method, load time, rows, files and the business dates covered'
AS
WITH loaded AS (
  -- bronze: loaded_at = _ingested_at
  SELECT 'bronze' AS layer, 'transactions' AS table_name, 'Auto Loader' AS load_method, _ingested_at AS loaded_at, _source_file, CAST(transaction_timestamp AS DATE) AS data_date FROM retail_dev.bronze.transactions
  UNION ALL SELECT 'bronze', 'inventory',             'Streaming table', _ingested_at, _source_file, CAST(snapshot_date AS DATE)    FROM retail_dev.bronze.inventory
  UNION ALL SELECT 'bronze', 'members_changes',       'Streaming table', _ingested_at, _source_file, CAST(change_ts AS DATE)        FROM retail_dev.bronze.members_changes
  UNION ALL SELECT 'bronze', 'coupon_redemptions',    'Streaming table', _ingested_at, _source_file, CAST(redemption_date AS DATE)  FROM retail_dev.bronze.coupon_redemptions
  UNION ALL SELECT 'bronze', 'promotions',            'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.promotions
  UNION ALL SELECT 'bronze', 'campaigns',             'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.campaigns
  UNION ALL SELECT 'bronze', 'coupons',               'Streaming table', _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.coupons
  UNION ALL SELECT 'bronze', 'stores',                'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.stores
  UNION ALL SELECT 'bronze', 'products',              'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.products
  UNION ALL SELECT 'bronze', 'campaign_descriptions', 'COPY INTO',       _ingested_at, _source_file, CAST(NULL AS DATE)             FROM retail_dev.bronze.campaign_descriptions
  -- silver: loaded_at = _processed_at (incremental tables of the silver pipeline)
  UNION ALL SELECT 'silver', 'transactions',            'Silver pipeline (dedup + expectations)', _processed_at, _source_file, CAST(transaction_timestamp AS DATE) FROM retail_dev.silver.transactions
  UNION ALL SELECT 'silver', 'transactions_quarantine', 'Silver pipeline (failed rules)',         _processed_at, _source_file, CAST(transaction_timestamp AS DATE) FROM retail_dev.silver.transactions_quarantine
  UNION ALL SELECT 'silver', 'inventory',               'Silver pipeline (streaming)',            _processed_at, _source_file, snapshot_date                       FROM retail_dev.silver.inventory
  UNION ALL SELECT 'silver', 'promotions',              'Silver pipeline (streaming)',            _processed_at, _source_file, CAST(NULL AS DATE)                  FROM retail_dev.silver.promotions
  UNION ALL SELECT 'silver', 'coupon_redemptions',      'Silver pipeline (streaming)',            _processed_at, _source_file, redemption_date                     FROM retail_dev.silver.coupon_redemptions
)
SELECT
  date_trunc('MINUTE', loaded_at)     AS load_time,        -- one load = one job / pipeline run
  layer,
  table_name,
  load_method,
  count(*)                            AS rows_loaded,
  count(DISTINCT _source_file)        AS files_loaded,
  min(data_date)                      AS first_data_date,
  max(data_date)                      AS last_data_date
FROM loaded
GROUP BY ALL
ORDER BY load_time, layer, table_name;
