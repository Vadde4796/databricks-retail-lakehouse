-- Phase 3 checks: run with  .\scripts\run_sql.ps1 -File src\sql\checks\silver_checks.sql
-- One result: quarantine contents, member versions (SCD2) and the duplicate check, as labelled rows.
SELECT 'quarantine' AS check_name,
       concat_ws(',', failed_rules) AS detail,
       concat('basket ', basket_id, ' product ', product_id, ' qty ', quantity, ' hh ', coalesce(household_id, 'NULL')) AS value
FROM retail_dev.silver.transactions_quarantine
UNION ALL
SELECT 'members: rows / members / current / closed versions', '',
       concat(count(*), ' / ', count(DISTINCT household_id), ' / ',
              count_if(__END_AT IS NULL), ' / ', count_if(__END_AT IS NOT NULL))
FROM retail_dev.silver.members
UNION ALL
SELECT 'members: status of current versions', membership_status, CAST(count(*) AS STRING)
FROM retail_dev.silver.members WHERE __END_AT IS NULL GROUP BY membership_status
UNION ALL
SELECT 'transactions: duplicate (basket, product) keys left', '',
       CAST(count(*) - count(DISTINCT basket_id, product_id) AS STRING)
FROM retail_dev.silver.transactions;
