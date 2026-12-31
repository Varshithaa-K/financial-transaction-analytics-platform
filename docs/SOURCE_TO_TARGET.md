# Source-to-target mapping

Source: synthetic Sparkov credit-card CSVs (fraudTrain.csv and fraudTest.csv).
The CSV loader discards names, street addresses, card numbers, dates of birth,
and geographic coordinates; only the fields below are stored. SHA-256 tokens
are deterministic for the synthetic dataset, not production PCI tokenization.

| CSV inputs | PostgreSQL source | Silver | Gold |
|---|---|---|---|
| trans_num | transactions.transaction_id | transaction_id | fact_transactions.transaction_id (grain) |
| cc_num | SHA-256 -> cardholders.card_token and transactions.card_token | card_token | dim_cardholder.card_token; fact cardholder_sk via effective-time lookup |
| city, state, job | cardholders.city/state/occupation | normalized attributes | SCD2 tracked attributes |
| merchant | SHA-256 -> merchants.merchant_key; merchant_name | merchant_key, merchant_name | dim_merchant (Type 1), fact merchant_sk |
| category | transaction_category | lowercased category | dim_category, fact category_sk |
| trans_date_trans_time | transaction_timestamp (TIMESTAMP WITHOUT TIME ZONE) | transaction_timestamp | fact timestamp, dim_date/date_key |
| amt | amount NUMERIC(18,2) | decimal(18,2) | fact amount |
| is_fraud | is_fraud BOOLEAN | is_fraud | fact is_fraud |
| file/row metadata | source_file, source_row_number | same | fact lineage |
| system ingestion time | ingested_at TIMESTAMPTZ | ingested_at | source_ingested_at; composite watermark |
| minimum/maximum observed transaction timestamps | first_seen_at, last_seen_at | same | dimension activity range |
| database update time | updated_at | updated_at | SCD2 effective timestamp for subsequent observed changes |
| CDC payload + Kafka metadata | Debezium/Kafka | deduplicated cdc_events | MERGE results plus control.cdc_event_progress |

Initial cardholder version is a baseline assumption: latest observed CSV attributes
are used as of first_seen_at. Actual historical attribute changes before the snapshot
are not reconstructed.

Physical model: managed Delta tables, four dimension keys (cardholder_sk, merchant_sk,
category_sk, date_key) and one fact row per transaction. SCD2 uses half-open time
intervals [effective_from, effective_to), NULL for the active interval, and one current
row per card token. The reusable processor allocates keys under a single-writer contract.
