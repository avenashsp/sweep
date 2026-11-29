-- FE release 2026.11c - ALTER tables that exist in one schema only
ALTER TABLE bss01104.coverage_limit ADD COLUMN review_date date;
ALTER TABLE bss01104.coverage_limit ALTER COLUMN limit_amount TYPE numeric(15,2);
ALTER TABLE bss01110.card_master ADD COLUMN card_network varchar(10) DEFAULT 'VISA';
ALTER TABLE bss01110.card_master ALTER COLUMN daily_limit SET DEFAULT 500;
ALTER TABLE bss01116.alt_fund ALTER COLUMN fund_name TYPE varchar(120);
ALTER TABLE bss01116.alt_fund ADD COLUMN lockup_months integer NOT NULL DEFAULT 12;
ALTER TABLE bss00098.ach_batch ADD COLUMN file_name varchar(60);
ALTER TABLE bcs.region_ref ADD COLUMN active_flag char(1) NOT NULL DEFAULT 'Y';
