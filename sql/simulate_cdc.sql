\set ON_ERROR_STOP on

-- Prevent accidental repeat execution.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM sparkov_source.transactions
        WHERE source_file = 'SIMULATED_CDC_BATCH_001'
    ) THEN
        RAISE EXCEPTION 'CDC test batch already exists';
    END IF;
END
$$;


-- 1. Cardholder UPDATE for SCD Type 2.

UPDATE sparkov_source.cardholders
SET
    city = 'SCD_CDC_CITY_C',
    updated_at = clock_timestamp()
WHERE card_token = (
    SELECT MIN(card_token)
    FROM sparkov_source.cardholders
);


-- 2. Insert two simulated transactions.

WITH seed AS (
    SELECT
        card_token,
        merchant_key,
        transaction_category
    FROM sparkov_source.transactions
    WHERE card_token = (
        SELECT MIN(card_token)
        FROM sparkov_source.cardholders
    )
    ORDER BY transaction_id
    LIMIT 1
)

INSERT INTO sparkov_source.transactions (
    transaction_id,
    card_token,
    merchant_key,
    transaction_category,
    amount,
    is_fraud,
    transaction_timestamp,
    source_file,
    source_row_number,
    ingested_at
)

SELECT
    MD5('finflow-cdc-transaction-' || demo.seq::TEXT),
    seed.card_token,
    seed.merchant_key,
    seed.transaction_category,
    demo.amount,
    FALSE,
    clock_timestamp() AT TIME ZONE 'UTC',
    'SIMULATED_CDC_BATCH_001',
    demo.seq,
    clock_timestamp()

FROM seed

CROSS JOIN (
    VALUES
        (1, 42.50),
        (2, 12.34)
) AS demo(seq, amount);


-- 3. Update first transaction.

UPDATE sparkov_source.transactions

SET amount = 52.50

WHERE transaction_id =
    MD5('finflow-cdc-transaction-1')

AND source_file = 'SIMULATED_CDC_BATCH_001';


-- 4. Delete second simulated transaction.

DELETE FROM sparkov_source.transactions

WHERE transaction_id =
    MD5('finflow-cdc-transaction-2')

AND source_file = 'SIMULATED_CDC_BATCH_001';


-- 5. Validate source metrics.

SELECT
    COUNT(*) AS total_transactions,
    COUNT(DISTINCT transaction_id) AS unique_transactions,
    SUM(amount) AS total_amount,
    COUNT(*) FILTER (WHERE is_fraud) AS fraud_count
FROM sparkov_source.transactions;