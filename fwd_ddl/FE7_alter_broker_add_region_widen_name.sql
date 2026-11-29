-- FE release 2026.11b - ALTER Oracle table bcs.broker: new columns, wider NAME (the audit table broker_a is widened too), new CHECK.
-- The view v_broker_banks reads NAME, so it is dropped before the type change and created again after it.
DROP VIEW IF EXISTS bcs.v_broker_banks;
ALTER TABLE bcs.broker ADD COLUMN region_code varchar(10) NOT NULL DEFAULT 'US';
ALTER TABLE bcs.broker ADD COLUMN onboarded_date date;
ALTER TABLE bcs.broker ALTER COLUMN name TYPE varchar(200);
ALTER TABLE bcs.broker_a ALTER COLUMN name TYPE varchar(200);
ALTER TABLE bcs.broker ADD CONSTRAINT ck_broker_region CHECK (region_code IN ('US','CA','EU')) NOT VALID;
ALTER TABLE bcs.broker VALIDATE CONSTRAINT ck_broker_region;
CREATE INDEX idx_broker_region ON bcs.broker (region_code);
CREATE VIEW bcs.v_broker_banks (brokerid, name, bank_count) AS
 SELECT b.brokerid, b.name, count(k.bankid)
   FROM bcs.broker b
   LEFT JOIN bcs.bank k ON k.brokerid = b.brokerid
  GROUP BY b.brokerid, b.name;
