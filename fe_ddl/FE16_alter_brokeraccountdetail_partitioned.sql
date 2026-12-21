-- FE release 2026.11c - ALTER the range-partitioned table brokeraccountdetail (bss01001, bss01105, bss01110): the change on the parent reaches all 10 partitions
ALTER TABLE bss01001.brokeraccountdetail ADD COLUMN broker_channel varchar(12) DEFAULT 'DIRECT';
ALTER TABLE bss01001.brokeraccountdetail ALTER COLUMN broker_ref TYPE varchar(30);
CREATE INDEX idx_bad_type_bss01001 ON bss01001.brokeraccountdetail (detail_type);

ALTER TABLE bss01105.brokeraccountdetail ADD COLUMN broker_channel varchar(12) DEFAULT 'DIRECT';
ALTER TABLE bss01105.brokeraccountdetail ALTER COLUMN broker_ref TYPE varchar(30);
CREATE INDEX idx_bad_type_bss01105 ON bss01105.brokeraccountdetail (detail_type);

ALTER TABLE bss01110.brokeraccountdetail ADD COLUMN broker_channel varchar(12) DEFAULT 'DIRECT';
ALTER TABLE bss01110.brokeraccountdetail ALTER COLUMN broker_ref TYPE varchar(30);
CREATE INDEX idx_bad_type_bss01110 ON bss01110.brokeraccountdetail (detail_type);
