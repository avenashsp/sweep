-- FE release 2026.11b - ALTER Oracle tables bcs.capacityplan (currency, wider PLANNAME, audit table too) and bcs.rate (comment)
ALTER TABLE bcs.capacityplan ADD COLUMN capacity_currency char(3) NOT NULL DEFAULT 'USD';
ALTER TABLE bcs.capacityplan ALTER COLUMN planname TYPE varchar(120);
ALTER TABLE bcs.capacityplan_a ALTER COLUMN planname TYPE varchar(120);
ALTER TABLE bcs.rate ADD COLUMN rate_comment varchar(200);
ALTER TABLE bcs.rate ALTER COLUMN usedailyrate SET DEFAULT 0;
