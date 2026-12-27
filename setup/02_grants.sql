-- Phase 6: who may read what. Permissions go to groups, never to single people.
-- Run after the groups exist in the account console and the gold tables carry their masks and row filter:
--   .\scripts\run_sql.ps1 -File setup\02_grants.sql
-- For another environment, change the catalog name in the GRANT ... ON CATALOG statements (*).
--
-- To read a table, a group needs USE CATALOG + USE SCHEMA + SELECT. Leaving any of them out keeps the group out.

-- Engineers: read everything, including raw files and unmasked bronze/silver
GRANT USE CATALOG, USE SCHEMA, SELECT, READ VOLUME, EXECUTE ON CATALOG retail_dev TO `retail_engineers`;   -- (*)

-- Analysts: gold only (email and phone stay masked)
GRANT USE CATALOG ON CATALOG retail_dev TO `retail_analysts`;                                              -- (*)
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `retail_analysts`;

-- Regional managers: two tables, and the row filter limits the first one to their region
GRANT USE CATALOG ON CATALOG retail_dev TO `retail_managers_east`;                                         -- (*)
GRANT USE SCHEMA ON SCHEMA gold TO `retail_managers_east`;
GRANT SELECT ON TABLE gold.daily_sales_by_store TO `retail_managers_east`;
GRANT SELECT ON TABLE gold.dim_date TO `retail_managers_east`;

GRANT USE CATALOG ON CATALOG retail_dev TO `retail_managers_west`;                                         -- (*)
GRANT USE SCHEMA ON SCHEMA gold TO `retail_managers_west`;
GRANT SELECT ON TABLE gold.daily_sales_by_store TO `retail_managers_west`;
GRANT SELECT ON TABLE gold.dim_date TO `retail_managers_west`;

GRANT USE CATALOG ON CATALOG retail_dev TO `retail_managers_central`;                                      -- (*)
GRANT USE SCHEMA ON SCHEMA gold TO `retail_managers_central`;
GRANT SELECT ON TABLE gold.daily_sales_by_store TO `retail_managers_central`;
GRANT SELECT ON TABLE gold.dim_date TO `retail_managers_central`;

GRANT USE CATALOG ON CATALOG retail_dev TO `retail_managers_south`;                                        -- (*)
GRANT USE SCHEMA ON SCHEMA gold TO `retail_managers_south`;
GRANT SELECT ON TABLE gold.daily_sales_by_store TO `retail_managers_south`;
GRANT SELECT ON TABLE gold.dim_date TO `retail_managers_south`;

-- retail_pii_readers gets no grant on purpose: it only unmasks contact details for people who already have access.
