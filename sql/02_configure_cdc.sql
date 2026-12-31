-- Run as the source database owner, after the historical load.
-- The replication login/password is created by scripts/configure_cdc.py.
ALTER TABLE sparkov_source.transactions REPLICA IDENTITY FULL;
ALTER TABLE sparkov_source.cardholders REPLICA IDENTITY FULL;
ALTER TABLE sparkov_source.merchants REPLICA IDENTITY FULL;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'finflow_cdc_publication'
    ) THEN
        CREATE PUBLICATION finflow_cdc_publication FOR TABLE
            sparkov_source.cardholders, sparkov_source.merchants,
            sparkov_source.transactions;
    END IF;
END
$$;
