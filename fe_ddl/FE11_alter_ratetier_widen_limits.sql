-- FE release 2026.11b - ALTER Oracle tables bcs.ratetier (wider limits, note, date index) and bcs.flattier (finer rate)
ALTER TABLE bcs.ratetier ALTER COLUMN tierlowerlimit TYPE numeric(21,6);
ALTER TABLE bcs.ratetier ALTER COLUMN tierupperlimit TYPE numeric(21,6);
ALTER TABLE bcs.ratetier ADD COLUMN tier_note varchar(100);
CREATE INDEX idx_ratetier_dates ON bcs.ratetier (effectivedate, expirationdate);
ALTER TABLE bcs.flattier ALTER COLUMN rate TYPE numeric(11,8);
