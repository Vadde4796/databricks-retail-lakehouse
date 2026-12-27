-- Phase 6: functions that decide who sees what in gold. Used by src/pipelines/gold/gold_star_schema.sql.
-- Run before the gold pipeline, because a pipeline can call functions but not create them:
--   .\scripts\run_sql.ps1 -File setup\01_access_functions.sql
--
-- is_account_group_member() checks the person running the query, so the same query gives different people
-- different results. Someone in none of the groups sees masked values and no rows.

-- Column masks: the real value only for members of retail_pii_readers
CREATE OR REPLACE FUNCTION ops.mask_email(email STRING)
RETURNS STRING
COMMENT 'Column mask: hides the part before the @, unless the reader is in retail_pii_readers'
RETURN CASE
  WHEN is_account_group_member('retail_pii_readers') THEN email
  ELSE regexp_replace(email, '^[^@]*', '****')
END;

CREATE OR REPLACE FUNCTION ops.mask_phone(phone STRING)
RETURNS STRING
COMMENT 'Column mask: hides the whole number, unless the reader is in retail_pii_readers'
RETURN CASE
  WHEN is_account_group_member('retail_pii_readers') THEN phone
  WHEN phone IS NOT NULL THEN '***-****'
END;

-- Row filter: engineers and analysts see every region, a regional manager only their own
CREATE OR REPLACE FUNCTION ops.can_see_region(region STRING)
RETURNS BOOLEAN
COMMENT 'Row filter: true when the reader may see rows of this region'
RETURN is_account_group_member('retail_engineers')
    OR is_account_group_member('retail_analysts')
    OR (region = 'East'    AND is_account_group_member('retail_managers_east'))
    OR (region = 'West'    AND is_account_group_member('retail_managers_west'))
    OR (region = 'Central' AND is_account_group_member('retail_managers_central'))
    OR (region = 'South'   AND is_account_group_member('retail_managers_south'));
