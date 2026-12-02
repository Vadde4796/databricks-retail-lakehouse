-- Bronze: Lakeflow streaming tables with read_files
--
-- Each streaming table incrementally loads new files from one landing folder (Auto Loader under the hood).
-- Pipeline settings (resources/bronze.pipeline.yml) put these tables in retail_dev.bronze and pass
-- ${landing_path}. Rows are kept exactly as received, plus _source_file and _ingested_at.

-- Member change feed (INSERT snapshot + daily UPDATEs) -> becomes SCD Type 2 in silver
CREATE OR REFRESH STREAMING TABLE members_changes
COMMENT 'Bronze: member change feed (CSV) - snapshot plus daily moves, tier changes, cancellations'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/members/',
  format => 'csv', header => true,
  schemaHints => 'household_id STRING, home_store_id STRING, zip_code STRING, change_ts TIMESTAMP'
);

-- Daily end-of-day inventory snapshots (generated)
CREATE OR REFRESH STREAMING TABLE inventory
COMMENT 'Bronze: daily inventory snapshots (JSON) per store and product'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/inventory/',
  format => 'json',
  schemaHints => 'store_id STRING, product_id STRING'
);

-- Weekly promotions (displays and mailers)
CREATE OR REFRESH STREAMING TABLE promotions
COMMENT 'Bronze: weekly in-store displays and mailer placements (CSV)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/promotions/',
  format => 'csv', header => true,
  schemaHints => 'product_id STRING, store_id STRING, display_location STRING, mailer_location STRING'
);

-- Campaign targeting (which household got which campaign)
CREATE OR REFRESH STREAMING TABLE campaigns
COMMENT 'Bronze: households targeted by each marketing campaign (CSV)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/campaigns/',
  format => 'csv', header => true,
  schemaHints => 'campaign_id STRING, household_id STRING'
);

-- Coupons and the products they cover
CREATE OR REFRESH STREAMING TABLE coupons
COMMENT 'Bronze: coupons and the products they apply to (CSV)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/coupons/',
  format => 'csv', header => true,
  schemaHints => 'coupon_upc STRING, product_id STRING, campaign_id STRING'
);

-- Coupon redemptions: first files arrive mid-February, so the schema is given explicitly
-- (an empty folder can't be inferred).
CREATE OR REFRESH STREAMING TABLE coupon_redemptions
COMMENT 'Bronze: coupons redeemed by members (CSV, daily)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/coupon_redemptions/',
  format => 'csv', header => true,
  schema => 'household_id STRING, coupon_upc STRING, campaign_id STRING, redemption_date DATE'
);
