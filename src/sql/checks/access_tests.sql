-- Phase 6 access tests. Run each query in the SQL editor, signed in as the test user (not as an admin or engineer),
-- once per role. Move the test user between groups in the account console, then sign out and in again.
--
-- Expected result per role:
--   query                     analyst            analyst + retail_pii_readers   retail_managers_east only
--   1 contact details         masked             real values                    refused
--   2 sales by region         4 regions          4 regions                      East only: 17 stores, $3,808.49
--   3 raw data (bronze)       refused            refused                        refused
-- (store and sales figures are for data loaded up to 2017-02-18)

-- 1. Contact details
SELECT household_id, email, phone FROM retail_dev.gold.dim_member LIMIT 5;

-- 2. Sales by region
SELECT region, count(DISTINCT store_id) AS stores, round(sum(sales), 2) AS sales
FROM retail_dev.gold.daily_sales_by_store GROUP BY region ORDER BY region;

-- 3. Raw data
SELECT * FROM retail_dev.bronze.members_changes LIMIT 5;
