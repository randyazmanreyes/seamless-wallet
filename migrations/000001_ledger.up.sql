-- Accounts are either player wallets or internal system accounts.
CREATE TABLE accounts (
    id         BIGSERIAL PRIMARY KEY,
    code       TEXT        NOT NULL UNIQUE,
    kind       TEXT        NOT NULL CHECK (kind IN ('player', 'system')),
    currency   CHAR(3)     NOT NULL DEFAULT 'USD',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Money paid to or returned by games, and money entering or leaving the
-- platform. Both may go negative: they mirror the players' side.
INSERT INTO accounts (code, kind) VALUES
    ('system:house', 'system'),
    ('system:cashier', 'system');

-- Cached balances exist only for player wallets. System accounts are touched
-- by every bet, so caching their balance would turn one row into a global
-- lock; their balance is derived from entries instead.
CREATE TABLE balances (
    account_id BIGINT      PRIMARY KEY REFERENCES accounts (id),
    balance    BIGINT      NOT NULL DEFAULT 0 CHECK (balance >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
    id          BIGSERIAL PRIMARY KEY,
    kind        TEXT        NOT NULL CHECK (kind IN ('deposit', 'withdraw', 'bet', 'win', 'refund', 'rollback')),
    provider    TEXT        NOT NULL,
    external_id TEXT        NOT NULL,
    account_id  BIGINT      NOT NULL REFERENCES accounts (id),
    amount      BIGINT      NOT NULL CHECK (amount > 0),
    round_id    TEXT,
    bet_id      BIGINT      REFERENCES transactions (id),
    status      TEXT        CHECK (status IN ('open', 'settled', 'refunded', 'rolled_back')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, external_id),
    CHECK ((kind = 'bet') = (status IS NOT NULL)),
    CHECK ((kind IN ('win', 'refund', 'rollback')) = (bet_id IS NOT NULL))
);

CREATE INDEX transactions_bet_id_idx ON transactions (bet_id);

CREATE TABLE entries (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id BIGINT NOT NULL REFERENCES transactions (id),
    account_id     BIGINT NOT NULL REFERENCES accounts (id),
    amount         BIGINT NOT NULL CHECK (amount <> 0)
);

CREATE INDEX entries_transaction_id_idx ON entries (transaction_id);
CREATE INDEX entries_account_id_idx ON entries (account_id);

-- Deferred to commit time so a transaction can insert its entries one by one;
-- the commit fails if they do not sum to zero.
CREATE FUNCTION entries_must_balance() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    total BIGINT;
BEGIN
    SELECT COALESCE(SUM(amount), 0) INTO total
    FROM entries
    WHERE transaction_id = NEW.transaction_id;

    IF total <> 0 THEN
        RAISE EXCEPTION 'transaction % is unbalanced: entries sum to %', NEW.transaction_id, total
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END
$$;

CREATE CONSTRAINT TRIGGER entries_balanced
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION entries_must_balance();

-- The ledger is append-only: corrections are new transactions, never edits.
CREATE FUNCTION entries_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger entries are append-only' USING ERRCODE = 'restrict_violation';
END
$$;

CREATE TRIGGER entries_no_update_delete
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION entries_append_only();

-- One row per (provider, external transaction id). The saved response is
-- returned verbatim to retries, including business rejections.
CREATE TABLE idempotency_keys (
    scope        TEXT        NOT NULL,
    key          TEXT        NOT NULL,
    request_hash BYTEA       NOT NULL,
    response     JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);

CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    subject      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
