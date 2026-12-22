package sqlite

const schemaDDL = `
CREATE TABLE IF NOT EXISTS tenant_heads (
    tenant_id TEXT PRIMARY KEY,
    last_seq  INTEGER NOT NULL CHECK (last_seq >= 0),
    last_hash BLOB NOT NULL CHECK (length(last_hash) = 32)
);

CREATE TABLE IF NOT EXISTS accounts (
    tenant_id            TEXT NOT NULL,
    account_id           TEXT NOT NULL,
    name                 TEXT NOT NULL,
    currency             TEXT NOT NULL,
    normal_side          INTEGER NOT NULL CHECK (normal_side IN (1, 2)),
    enforce_non_negative INTEGER NOT NULL CHECK (enforce_non_negative IN (0, 1)),
    posted_debits        INTEGER NOT NULL DEFAULT 0 CHECK (posted_debits >= 0),
    posted_credits       INTEGER NOT NULL DEFAULT 0 CHECK (posted_credits >= 0),
    pending_debits       INTEGER NOT NULL DEFAULT 0 CHECK (pending_debits >= 0),
    pending_credits      INTEGER NOT NULL DEFAULT 0 CHECK (pending_credits >= 0),
    created_ns           INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE IF NOT EXISTS journal_entries (
    tenant_id       TEXT NOT NULL,
    seq             INTEGER NOT NULL CHECK (seq >= 1),
    entry_id        TEXT NOT NULL,
    entry_type      TEXT NOT NULL CHECK (entry_type IN ('transfer', 'hold_capture', 'hold_void', 'hold_expired')),
    idempotency_key TEXT NOT NULL,
    hold_id         TEXT NOT NULL DEFAULT '',
    currency        TEXT NOT NULL,
    metadata_json   TEXT NOT NULL DEFAULT '{}',
    committed_ns    INTEGER NOT NULL,
    prev_hash       BLOB NOT NULL CHECK (length(prev_hash) = 32),
    entry_hash      BLOB NOT NULL CHECK (length(entry_hash) = 32),
    PRIMARY KEY (tenant_id, seq),
    UNIQUE (tenant_id, entry_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS ledger_postings (
    tenant_id    TEXT NOT NULL,
    entry_seq    INTEGER NOT NULL,
    leg_index    INTEGER NOT NULL CHECK (leg_index >= 0),
    entry_id     TEXT NOT NULL,
    account_id   TEXT NOT NULL,
    direction    INTEGER NOT NULL CHECK (direction IN (1, 2)),
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    PRIMARY KEY (tenant_id, entry_seq, leg_index),
    FOREIGN KEY (tenant_id, entry_seq) REFERENCES journal_entries(tenant_id, seq),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_postings_account
    ON ledger_postings(tenant_id, account_id);

CREATE TABLE IF NOT EXISTS holds (
    tenant_id         TEXT NOT NULL,
    hold_id           TEXT NOT NULL,
    idempotency_key   TEXT NOT NULL,
    debit_account_id  TEXT NOT NULL,
    credit_account_id TEXT NOT NULL,
    currency          TEXT NOT NULL,
    amount_minor      INTEGER NOT NULL CHECK (amount_minor > 0),
    captured_minor    INTEGER NOT NULL DEFAULT 0 CHECK (captured_minor >= 0 AND captured_minor <= amount_minor),
    status            TEXT NOT NULL CHECK (status IN ('active', 'captured', 'voided', 'expired')),
    capture_entry_id  TEXT NOT NULL DEFAULT '',
    expires_ns        INTEGER NOT NULL,
    created_ns        INTEGER NOT NULL,
    updated_ns        INTEGER NOT NULL,
    metadata_json     TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (tenant_id, hold_id),
    UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, debit_account_id) REFERENCES accounts(tenant_id, account_id),
    FOREIGN KEY (tenant_id, credit_account_id) REFERENCES accounts(tenant_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_holds_expiry
    ON holds(status, expires_ns);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id     TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    op_type       TEXT NOT NULL,
    request_hash  BLOB NOT NULL CHECK (length(request_hash) = 32),
    response_json TEXT NOT NULL,
    created_ns    INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, idem_key)
);

CREATE TRIGGER IF NOT EXISTS trg_journal_entries_no_update
BEFORE UPDATE ON journal_entries
BEGIN
    SELECT RAISE(ABORT, 'ledger: journal_entries is append-only; UPDATE prohibited');
END;

CREATE TRIGGER IF NOT EXISTS trg_journal_entries_no_delete
BEFORE DELETE ON journal_entries
BEGIN
    SELECT RAISE(ABORT, 'ledger: journal_entries is append-only; DELETE prohibited');
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_postings_no_update
BEFORE UPDATE ON ledger_postings
BEGIN
    SELECT RAISE(ABORT, 'ledger: ledger_postings is append-only; UPDATE prohibited');
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_postings_no_delete
BEFORE DELETE ON ledger_postings
BEGIN
    SELECT RAISE(ABORT, 'ledger: ledger_postings is append-only; DELETE prohibited');
END;
`
