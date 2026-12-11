DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS entries;
DROP FUNCTION IF EXISTS entries_append_only();
DROP FUNCTION IF EXISTS entries_must_balance();
DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS balances;
DROP TABLE IF EXISTS accounts;
