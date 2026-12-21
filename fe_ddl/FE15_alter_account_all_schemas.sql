-- FE release 2026.11c - ALTER the shared Oracle table account in all ten schemas: wider BALANCE, currency, last statement date.
-- The views v_account_summary / v_high_balance_customers read BALANCE, so they are dropped before the type change and created again after it.
DO $$
DECLARE s text;
BEGIN
    FOREACH s IN ARRAY ARRAY['bcs', 'bss00098', 'bss01001', 'bss01104', 'bss01105', 'bss01108', 'bss01110', 'bss01112', 'bss01115', 'bss01116'] LOOP
        EXECUTE format('DROP VIEW IF EXISTS %I.v_high_balance_customers', s);
        EXECUTE format('DROP VIEW IF EXISTS %I.v_account_summary', s);
        EXECUTE format('ALTER TABLE %I.account ALTER COLUMN balance TYPE numeric(18,2)', s);
        EXECUTE format('ALTER TABLE %I.account ADD COLUMN currency char(3) NOT NULL DEFAULT ''USD''', s);
        EXECUTE format('ALTER TABLE %I.account ADD COLUMN last_statement_date date', s);
        EXECUTE format($v$CREATE VIEW %1$I.v_account_summary (customer_id, customer_name, account_count, total_balance) AS
                          SELECT c.customer_id, c.customer_name, count(a.account_id), COALESCE(sum(a.balance), 0)
                            FROM %1$I.customer c LEFT JOIN %1$I.account a ON a.customer_id = c.customer_id
                           GROUP BY c.customer_id, c.customer_name$v$, s);
        EXECUTE format($v$CREATE VIEW %1$I.v_high_balance_customers (customer_id, customer_name, total_balance) AS
                          SELECT x.customer_id, x.customer_name, x.total_balance FROM %1$I.v_account_summary x WHERE x.total_balance >= 20000$v$, s);
    END LOOP;
END $$;
