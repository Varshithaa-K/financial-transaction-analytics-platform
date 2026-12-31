CREATE SCHEMA IF NOT EXISTS sparkov_source;
CREATE TABLE IF NOT EXISTS sparkov_source.cardholders (
    card_token varchar(64) PRIMARY KEY,
    city text, state text, occupation text,
    first_seen_at timestamp NOT NULL,
    last_seen_at timestamp NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (first_seen_at <= last_seen_at)
);
CREATE TABLE IF NOT EXISTS sparkov_source.merchants (
    merchant_key varchar(64) PRIMARY KEY,
    merchant_name text NOT NULL,
    first_seen_at timestamp NOT NULL,
    last_seen_at timestamp NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (first_seen_at <= last_seen_at)
);
CREATE TABLE IF NOT EXISTS sparkov_source.transactions (
    transaction_id text PRIMARY KEY,
    card_token varchar(64) NOT NULL REFERENCES sparkov_source.cardholders,
    merchant_key varchar(64) NOT NULL REFERENCES sparkov_source.merchants,
    transaction_category text NOT NULL,
    amount numeric(18,2) NOT NULL CHECK (amount > 0),
    is_fraud boolean NOT NULL,
    transaction_timestamp timestamp NOT NULL,
    source_file text NOT NULL,
    source_row_number bigint NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS transactions_ingestion_cursor
    ON sparkov_source.transactions (ingested_at, transaction_id COLLATE "C");
