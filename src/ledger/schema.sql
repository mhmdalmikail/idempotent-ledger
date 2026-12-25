-- Applied at startup. Every statement is safe to run more than once.

CREATE TABLE IF NOT EXISTS accounts (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name           TEXT        NOT NULL,
    currency       CHAR(3)     NOT NULL,
    balance_cents  BIGINT      NOT NULL DEFAULT 0,
    -- Only the system "external world" account may go negative (it is the source of deposits).
    allow_negative BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT balance_non_negative CHECK (allow_negative OR balance_cents >= 0)
);

CREATE TABLE IF NOT EXISTS transfers (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    from_account_id UUID        NOT NULL REFERENCES accounts(id),
    to_account_id   UUID        NOT NULL REFERENCES accounts(id),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0),
    currency        CHAR(3)     NOT NULL,
    idempotency_key TEXT        NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account_id <> to_account_id)
);

-- Optional free-text note, written by whoever sends the transfer (so: untrusted input for readers).
ALTER TABLE transfers ADD COLUMN IF NOT EXISTS memo TEXT;

-- Double-entry bookkeeping: every transfer writes one debit (-) and one credit (+).
-- Invariant: SUM(amount_cents) over all entries is always 0.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id           BIGSERIAL PRIMARY KEY,
    transfer_id  UUID        NOT NULL REFERENCES transfers(id),
    account_id   UUID        NOT NULL REFERENCES accounts(id),
    amount_cents BIGINT      NOT NULL CHECK (amount_cents <> 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_entries_account_idx ON ledger_entries (account_id, id);
CREATE INDEX IF NOT EXISTS ledger_entries_transfer_idx ON ledger_entries (transfer_id);

-- One row per client-supplied Idempotency-Key. The stored response is replayed on retries.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key           TEXT PRIMARY KEY,
    request_hash  TEXT        NOT NULL,
    status_code   INT,
    response_body JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: events are written in the same transaction as the business change,
-- then delivered asynchronously by the worker. No event is lost, none is sent for a rolled-back write.
CREATE TABLE IF NOT EXISTS outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts        INT         NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    published_at    TIMESTAMPTZ,
    dead_lettered   BOOLEAN     NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox_events (next_attempt_at, id)
    WHERE published_at IS NULL AND NOT dead_lettered;

INSERT INTO accounts (id, name, currency, allow_negative)
VALUES ('00000000-0000-0000-0000-000000000001', 'external', 'USD', TRUE)
ON CONFLICT (id) DO NOTHING;
