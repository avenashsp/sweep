-- FE release 2026.11c - ALTER the shared Oracle table customer in all ten schemas: risk segment, KYC date, wider phone, CHECK, index
DO $$
DECLARE s text;
BEGIN
    FOREACH s IN ARRAY ARRAY['bcs', 'bss00098', 'bss01001', 'bss01104', 'bss01105', 'bss01108', 'bss01110', 'bss01112', 'bss01115', 'bss01116'] LOOP
        EXECUTE format('ALTER TABLE %I.customer ADD COLUMN risk_segment varchar(10) NOT NULL DEFAULT ''STANDARD''', s);
        EXECUTE format('ALTER TABLE %I.customer ADD COLUMN kyc_review_date date', s);
        EXECUTE format('ALTER TABLE %I.customer ALTER COLUMN phone TYPE varchar(30)', s);
        EXECUTE format('ALTER TABLE %I.customer ADD CONSTRAINT ck_customer_risk CHECK (risk_segment IN (''LOW'',''STANDARD'',''HIGH'')) NOT VALID', s);
        EXECUTE format('ALTER TABLE %I.customer VALIDATE CONSTRAINT ck_customer_risk', s);
        EXECUTE format('CREATE INDEX idx_customer_risk ON %I.customer (risk_segment)', s);
    END LOOP;
END $$;
