\set ON_ERROR_STOP on
-- Optional: three CDC events and no surviving transaction.
-- Run only after the connector is RUNNING and original replay has passed.
-- This intentionally writes synthetic source data and retains the change history.
SELECT md5('finflow-v2-smoke-' || clock_timestamp()::text || random()::text) AS smoke_id \gset
\echo Smoke transaction :smoke_id
BEGIN;
INSERT INTO sparkov_source.transactions (
    transaction_id, card_token, merchant_key, transaction_category,
    amount, is_fraud, transaction_timestamp, source_file, source_row_number, ingested_at
)
SELECT :'smoke_id', card_token, merchant_key, transaction_category,
       12.34, false, transaction_timestamp, 'SIMULATED_CDC_V2_SMOKE', 1, clock_timestamp()
FROM sparkov_source.transactions
ORDER BY transaction_id LIMIT 1;
UPDATE sparkov_source.transactions SET amount=25.67 WHERE transaction_id=:'smoke_id';
DELETE FROM sparkov_source.transactions WHERE transaction_id=:'smoke_id';
COMMIT;
SELECT count(*) AS remaining_smoke_rows FROM sparkov_source.transactions WHERE transaction_id=:'smoke_id';
