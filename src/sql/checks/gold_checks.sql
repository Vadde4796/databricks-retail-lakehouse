-- Phase 4 checks: run with  .\scripts\run_sql.ps1 -File src\sql\checks\gold_checks.sql
SELECT 'fact rows / silver rows' AS check_name,
       concat((SELECT count(*) FROM retail_dev.gold.fact_sales), ' / ', (SELECT count(*) FROM retail_dev.silver.transactions)) AS value
UNION ALL
SELECT 'fact sales total = silver sales total',
       concat((SELECT round(sum(sales_value), 2) FROM retail_dev.gold.fact_sales), ' / ',
              (SELECT round(sum(sales_value), 2) FROM retail_dev.silver.transactions))
UNION ALL
SELECT 'fact lines on unknown product', CAST(count(*) AS STRING) FROM retail_dev.gold.fact_sales WHERE product_sk = -1
UNION ALL
-- point-in-time join: sales by members who changed version, split by old/new version
SELECT 'sales on old (closed) member versions', CAST(count(*) AS STRING)
FROM retail_dev.gold.fact_sales f JOIN retail_dev.gold.dim_member m USING (member_sk) WHERE NOT m.is_current
UNION ALL
SELECT 'daily_sales_by_store total sales', CAST(round(sum(sales), 2) AS STRING) FROM retail_dev.gold.daily_sales_by_store
UNION ALL
-- payment_method arrived on 2017-02-15; earlier sales are 'Not recorded'
SELECT 'bronze lines with payment_method', CAST(count(payment_method) AS STRING) FROM retail_dev.bronze.transactions
UNION ALL
SELECT 'baskets with more than one payment method (expect 0)', CAST(count(*) AS STRING)
FROM (SELECT basket_id FROM retail_dev.gold.fact_sales GROUP BY basket_id HAVING count(DISTINCT payment_method) > 1)
UNION ALL
SELECT concat('payment method ', payment_method),
       concat(count(*), ' lines, $', round(sum(sales_value), 2), ', ', min(date_key), ' to ', max(date_key))
FROM retail_dev.gold.fact_sales GROUP BY payment_method
UNION ALL
SELECT concat('top 3 product #', sales_rank), concat(department, ' / ', product_type, ' / $', sales)
FROM retail_dev.gold.top_products WHERE sales_rank <= 3
UNION ALL
SELECT concat('income band ', income_band), concat(members, ' members, $', sales, ', avg basket $', avg_basket_value)
FROM retail_dev.gold.member_spend_by_income;
