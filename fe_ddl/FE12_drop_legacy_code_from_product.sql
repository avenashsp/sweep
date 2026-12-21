-- FE release 2026.11b - the legacy column of bcs.product is dropped. The S3 file still carries LEGACY_CODE, so the loaders must ignore it.
-- sweep:ignore-column bcs.product.legacy_code
ALTER TABLE bcs.product DROP COLUMN legacy_code;
