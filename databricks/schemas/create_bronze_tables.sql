-- BankOps AI generated banking schemas
-- Source: contracts/banking_entities.yaml
-- Managed Delta tables
-- Do not edit manually

CREATE TABLE IF NOT EXISTS bankops.bronze.`branches` (
    `branch_id` STRING,
    `branch_name` STRING,
    `city` STRING,
    `country` STRING,
    `status` STRING,
    `created_at` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze branches records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`customers` (
    `customer_id` STRING,
    `first_name` STRING,
    `last_name` STRING,
    `email` STRING,
    `date_of_birth` DATE,
    `customer_segment` STRING,
    `risk_rating` STRING,
    `kyc_status` STRING,
    `status` STRING,
    `created_at` TIMESTAMP,
    `updated_at` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze customers records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`accounts` (
    `account_id` STRING,
    `customer_id` STRING,
    `branch_id` STRING,
    `account_type` STRING,
    `currency` STRING,
    `opening_balance_pence` BIGINT,
    `status` STRING,
    `opened_at` TIMESTAMP,
    `updated_at` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze accounts records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`transactions` (
    `transaction_id` STRING,
    `account_id` STRING,
    `transaction_type` STRING,
    `direction` STRING,
    `amount_pence` BIGINT,
    `currency` STRING,
    `status` STRING,
    `channel` STRING,
    `transaction_timestamp` TIMESTAMP,
    `ingestion_timestamp` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze transactions records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`card_payments` (
    `payment_id` STRING,
    `account_id` STRING,
    `merchant_id` STRING,
    `merchant_category` STRING,
    `amount_pence` BIGINT,
    `currency` STRING,
    `payment_status` STRING,
    `payment_timestamp` TIMESTAMP,
    `ingestion_timestamp` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze card_payments records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`loans` (
    `loan_id` STRING,
    `customer_id` STRING,
    `loan_type` STRING,
    `principal_pence` BIGINT,
    `interest_rate_bps` INT,
    `term_months` INT,
    `outstanding_balance_pence` BIGINT,
    `status` STRING,
    `issued_at` TIMESTAMP,
    `updated_at` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze loans records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`settlements` (
    `settlement_id` STRING,
    `payment_id` STRING,
    `gross_amount_pence` BIGINT,
    `fee_pence` BIGINT,
    `net_amount_pence` BIGINT,
    `currency` STRING,
    `settlement_status` STRING,
    `settlement_timestamp` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze settlements records';

CREATE TABLE IF NOT EXISTS bankops.bronze.`customer_changes` (
    `event_id` STRING,
    `customer_id` STRING,
    `operation` STRING,
    `event_sequence` BIGINT,
    `before` STRUCT<`customer_id`: STRING, `first_name`: STRING, `last_name`: STRING, `email`: STRING, `date_of_birth`: DATE, `customer_segment`: STRING, `risk_rating`: STRING, `kyc_status`: STRING, `status`: STRING, `created_at`: TIMESTAMP, `updated_at`: TIMESTAMP>,
    `after` STRUCT<`customer_id`: STRING, `first_name`: STRING, `last_name`: STRING, `email`: STRING, `date_of_birth`: DATE, `customer_segment`: STRING, `risk_rating`: STRING, `kyc_status`: STRING, `status`: STRING, `created_at`: TIMESTAMP, `updated_at`: TIMESTAMP>,
    `event_timestamp` TIMESTAMP,
    `ingestion_timestamp` TIMESTAMP
)
USING DELTA
COMMENT 'BankOps AI bronze customer_changes records';
