-- Phase 6 access audit: where is the personal data, what protects it, and who can read what?
-- Uses only the catalog's own metadata, so it needs no account-admin rights:
--   .\scripts\run_sql.ps1 -File src\sql\checks\access_audit.sql

-- 1. Every column tagged as personal data, and its mask (none expected in bronze and silver: engineers only)
SELECT t.schema_name, t.table_name, t.column_name, t.tag_value AS pii_type, coalesce(m.mask_name, 'no mask') AS mask
FROM information_schema.column_tags t
LEFT JOIN information_schema.column_masks m
  ON  m.table_schema = t.schema_name AND m.table_name = t.table_name AND m.column_name = t.column_name
WHERE t.tag_name = 'pii'
ORDER BY ALL;

-- 2. Tables with a row filter
SELECT table_schema, table_name, filter_name, target_columns
FROM information_schema.row_filters;

-- 3. What each project group may do, and at which level it was granted
SELECT grantee, granted_on, array_join(sort_array(collect_set(privilege_type)), ', ') AS privileges
FROM (
            SELECT grantee, concat('catalog ', catalog_name) AS granted_on, privilege_type
            FROM information_schema.catalog_privileges WHERE inherited_from = 'NONE'
  UNION ALL SELECT grantee, concat('schema ', schema_name), privilege_type
            FROM information_schema.schema_privileges  WHERE inherited_from = 'NONE'
  UNION ALL SELECT grantee, concat('table ', table_schema, '.', table_name), privilege_type
            FROM information_schema.table_privileges   WHERE inherited_from = 'NONE'
)
WHERE startswith(grantee, 'retail_')
GROUP BY grantee, granted_on
ORDER BY grantee, granted_on;
