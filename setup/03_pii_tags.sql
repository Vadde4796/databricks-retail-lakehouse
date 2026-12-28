-- Phase 6: label every column that holds personal contact details, in all three layers, so it can be found.
-- A tag is only a label: it does not hide anything. In gold the column masks do that; bronze and silver are
-- open to engineers only. Safe to run again.
--   .\scripts\run_sql.ps1 -File setup\03_pii_tags.sql

SET TAG ON COLUMN bronze.members_changes.email    pii = email;
SET TAG ON COLUMN bronze.members_changes.phone    pii = phone;
SET TAG ON COLUMN bronze.members_changes.zip_code pii = location;

SET TAG ON COLUMN silver.members.email    pii = email;
SET TAG ON COLUMN silver.members.phone    pii = phone;
SET TAG ON COLUMN silver.members.zip_code pii = location;

SET TAG ON COLUMN gold.dim_member.email    pii = email;
SET TAG ON COLUMN gold.dim_member.phone    pii = phone;
SET TAG ON COLUMN gold.dim_member.zip_code pii = location;
