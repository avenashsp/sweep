-- FE release 2026.11b - ALTER Oracle table bcs.bank: new columns, wider DISPLAYNAME (audit table bank_a too), index.
-- The views v_bank_capacity / v_high_capacity_bank read DISPLAYNAME, so they are dropped before the type change and created again after it.
DROP VIEW IF EXISTS bcs.v_high_capacity_banks;
DROP VIEW IF EXISTS bcs.v_bank_capacity;
ALTER TABLE bcs.bank ADD COLUMN swift_code varchar(11);
ALTER TABLE bcs.bank ADD COLUMN charter_type varchar(10) NOT NULL DEFAULT 'STATE';
ALTER TABLE bcs.bank ALTER COLUMN displayname TYPE varchar(255);
ALTER TABLE bcs.bank_a ALTER COLUMN displayname TYPE varchar(255);
ALTER TABLE bcs.bank ADD CONSTRAINT ck_bank_charter CHECK (charter_type IN ('STATE','NATIONAL','FEDERAL')) NOT VALID;
ALTER TABLE bcs.bank VALIDATE CONSTRAINT ck_bank_charter;
CREATE INDEX idx_bank_state ON bcs.bank (state);
CREATE VIEW bcs.v_bank_capacity (brokerid, bankid, displayname, total_capacity) AS
 SELECT k.brokerid, k.bankid, k.displayname, COALESCE(sum(p.bankcapacity), 0::numeric)
   FROM bcs.bank k
   JOIN bcs.cusip c ON c.bankid = k.bankid
   JOIN bcs.cusipcusipgroup g ON g.cusipid = c.cusipid
   JOIN bcs.capacityplan p ON p.cusipgroupid = g.cusipgroupid
  GROUP BY k.brokerid, k.bankid, k.displayname;
CREATE VIEW bcs.v_high_capacity_banks (brokerid, bankid, displayname, total_capacity) AS
 SELECT v.brokerid, v.bankid, v.displayname, v.total_capacity
   FROM bcs.v_bank_capacity v
  WHERE v.total_capacity >= 10000000::numeric;
