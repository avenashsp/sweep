-- FE release 2026.11b - ALTER Oracle table bcs.cusip: status and issue date, CHECK constraint, index
ALTER TABLE bcs.cusip ADD COLUMN cusip_status varchar(10) NOT NULL DEFAULT 'ACTIVE';
ALTER TABLE bcs.cusip ADD COLUMN issue_date date;
ALTER TABLE bcs.cusip ADD CONSTRAINT ck_cusip_status CHECK (cusip_status IN ('ACTIVE','CLOSED','PENDING')) NOT VALID;
ALTER TABLE bcs.cusip ALTER COLUMN description TYPE varchar(200);
CREATE INDEX idx_cusip_status ON bcs.cusip (cusip_status);
