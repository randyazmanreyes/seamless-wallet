-- A rollback can arrive before the bet it cancels (the provider timed out
-- waiting for us and gave up). The rollback is accepted with no movement and
-- leaves this marker, so the late bet is refused instead of being debited
-- as a bet nobody can roll back any more.
CREATE TABLE cancelled_bets (
    provider       TEXT        NOT NULL,
    bet_tx_id      TEXT        NOT NULL,
    account_id     BIGINT      NOT NULL REFERENCES accounts (id),
    rollback_tx_id TEXT        NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Scoped to the player: another player's bet that reuses the id is
    -- unrelated and must not be blocked.
    PRIMARY KEY (provider, bet_tx_id, account_id)
);
