package postgres

const schemaDDL = `
CREATE TABLE IF NOT EXISTS tenant_heads (
    tenant_id TEXT PRIMARY KEY,
    last_seq  BIGINT NOT NULL CHECK (last_seq >= 0),
    last_hash BYTEA NOT NULL CHECK (octet_length(last_hash) = 32)
);

CREATE TABLE IF NOT EXISTS accounts (
    tenant_id            TEXT NOT NULL,
    account_id           TEXT NOT NULL,
    name                 TEXT NOT NULL,
    currency             TEXT NOT NULL,
    normal_side          SMALLINT NOT NULL CHECK (normal_side IN (1, 2)),
    enforce_non_negative BOOLEAN NOT NULL DEFAULT FALSE,
    posted_debits        BIGINT NOT NULL DEFAULT 0 CHECK (posted_debits >= 0),
    posted_credits       BIGINT NOT NULL DEFAULT 0 CHECK (posted_credits >= 0),
    pending_debits       BIGINT NOT NULL DEFAULT 0 CHECK (pending_debits >= 0),
    pending_credits      BIGINT NOT NULL DEFAULT 0 CHECK (pending_credits >= 0),
    created_ns           BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE IF NOT EXISTS journal_entries (
    tenant_id       TEXT NOT NULL,
    seq             BIGINT NOT NULL CHECK (seq >= 1),
    entry_id        TEXT NOT NULL,
    entry_type      TEXT NOT NULL CHECK (entry_type IN ('transfer', 'hold_capture', 'hold_void', 'hold_expired')),
    idempotency_key TEXT NOT NULL,
    hold_id         TEXT NOT NULL DEFAULT '',
    currency        TEXT NOT NULL,
    metadata_json   TEXT NOT NULL DEFAULT '{}',
    committed_ns    BIGINT NOT NULL,
    prev_hash       BYTEA NOT NULL CHECK (octet_length(prev_hash) = 32),
    entry_hash      BYTEA NOT NULL CHECK (octet_length(entry_hash) = 32),
    PRIMARY KEY (tenant_id, seq),
    UNIQUE (tenant_id, entry_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS ledger_postings (
    tenant_id    TEXT NOT NULL,
    entry_seq    BIGINT NOT NULL,
    leg_index    INTEGER NOT NULL CHECK (leg_index >= 0),
    entry_id     TEXT NOT NULL,
    account_id   TEXT NOT NULL,
    direction    SMALLINT NOT NULL CHECK (direction IN (1, 2)),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    PRIMARY KEY (tenant_id, entry_seq, leg_index),
    FOREIGN KEY (tenant_id, entry_seq) REFERENCES journal_entries(tenant_id, seq),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_pg_postings_account
    ON ledger_postings(tenant_id, account_id);

CREATE TABLE IF NOT EXISTS holds (
    tenant_id         TEXT NOT NULL,
    hold_id           TEXT NOT NULL,
    idempotency_key   TEXT NOT NULL,
    debit_account_id  TEXT NOT NULL,
    credit_account_id TEXT NOT NULL,
    currency          TEXT NOT NULL,
    amount_minor      BIGINT NOT NULL CHECK (amount_minor > 0),
    captured_minor    BIGINT NOT NULL DEFAULT 0 CHECK (captured_minor >= 0 AND captured_minor <= amount_minor),
    status            TEXT NOT NULL CHECK (status IN ('active', 'captured', 'voided', 'expired')),
    capture_entry_id  TEXT NOT NULL DEFAULT '',
    expires_ns        BIGINT NOT NULL,
    created_ns        BIGINT NOT NULL,
    updated_ns        BIGINT NOT NULL,
    metadata_json     TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (tenant_id, hold_id),
    UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, debit_account_id) REFERENCES accounts(tenant_id, account_id),
    FOREIGN KEY (tenant_id, credit_account_id) REFERENCES accounts(tenant_id, account_id)
);

CREATE INDEX IF NOT EXISTS idx_pg_holds_expiry
    ON holds(status, expires_ns);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id     TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    op_type       TEXT NOT NULL,
    request_hash  BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    response_json TEXT NOT NULL,
    created_ns    BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, idem_key)
);

CREATE TABLE IF NOT EXISTS fx_conversions (
    tenant_id                  TEXT NOT NULL,
    conversion_id              TEXT NOT NULL,
    idempotency_key            TEXT NOT NULL,
    source_entry_seq           BIGINT NOT NULL CHECK (source_entry_seq >= 1),
    dest_entry_seq             BIGINT NOT NULL CHECK (dest_entry_seq = source_entry_seq + 1),
    source_account_id          TEXT NOT NULL,
    source_clearing_account_id TEXT NOT NULL,
    fee_account_id             TEXT NOT NULL DEFAULT '',
    dest_clearing_account_id   TEXT NOT NULL,
    dest_account_id            TEXT NOT NULL,
    rounding_account_id        TEXT NOT NULL,
    source_currency            TEXT NOT NULL,
    dest_currency              TEXT NOT NULL CHECK (source_currency <> dest_currency),
    source_amount_minor        BIGINT NOT NULL CHECK (source_amount_minor > 0),
    fee_minor                  BIGINT NOT NULL CHECK (fee_minor >= 0 AND fee_minor < source_amount_minor),
    net_source_minor           BIGINT NOT NULL CHECK (net_source_minor = source_amount_minor - fee_minor),
    base_dest_minor            BIGINT NOT NULL CHECK (base_dest_minor >= 0),
    rounding_delta_minor       BIGINT NOT NULL CHECK (rounding_delta_minor IN (0, 1)),
    dest_amount_minor          BIGINT NOT NULL CHECK (dest_amount_minor = base_dest_minor + rounding_delta_minor AND dest_amount_minor > 0),
    rate_num                   BIGINT NOT NULL CHECK (rate_num > 0),
    rate_den                   BIGINT NOT NULL CHECK (rate_den > 0),
    remainder_num              BIGINT NOT NULL CHECK (remainder_num >= 0 AND remainder_num < rate_den),
    rounding_mode              TEXT NOT NULL CHECK (rounding_mode IN ('floor', 'ceil', 'half_even')),
    committed_ns               BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, conversion_id),
    UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, source_entry_seq) REFERENCES journal_entries(tenant_id, seq),
    FOREIGN KEY (tenant_id, dest_entry_seq) REFERENCES journal_entries(tenant_id, seq)
);

CREATE TABLE IF NOT EXISTS journal_entry_effective_dates (
    tenant_id    TEXT NOT NULL,
    entry_seq    BIGINT NOT NULL CHECK (entry_seq >= 1),
    effective_ns BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, entry_seq),
    FOREIGN KEY (tenant_id, entry_seq) REFERENCES journal_entries(tenant_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_pg_effective_dates_tenant_ts
    ON journal_entry_effective_dates(tenant_id, effective_ns, entry_seq);

CREATE TABLE IF NOT EXISTS tenant_schema_watermarks (
    tenant_id                       TEXT PRIMARY KEY,
    effective_date_enforced_from_seq BIGINT NOT NULL CHECK (effective_date_enforced_from_seq >= 1)
);

CREATE TABLE IF NOT EXISTS scheduled_entries (
    tenant_id        TEXT NOT NULL,
    schedule_id      TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    currency         TEXT NOT NULL,
    legs_json        TEXT NOT NULL,
    metadata_json    TEXT NOT NULL DEFAULT '{}',
    effective_ns     BIGINT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('pending', 'posted', 'failed', 'canceled')),
    posted_entry_id  TEXT NOT NULL DEFAULT '',
    posted_entry_seq BIGINT NOT NULL DEFAULT 0 CHECK (posted_entry_seq >= 0),
    failure_reason   TEXT NOT NULL DEFAULT '',
    created_ns       BIGINT NOT NULL,
    updated_ns       BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, schedule_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_pg_scheduled_entries_due
    ON scheduled_entries(status, effective_ns, tenant_id, schedule_id);

CREATE TABLE IF NOT EXISTS tenant_outbox_heads (
    tenant_id       TEXT PRIMARY KEY,
    last_event_seq  BIGINT NOT NULL CHECK (last_event_seq >= 0),
    last_event_hash BYTEA NOT NULL CHECK (octet_length(last_event_hash) = 32)
);

CREATE TABLE IF NOT EXISTS outbox_events (
    tenant_id       TEXT NOT NULL,
    event_seq       BIGINT NOT NULL CHECK (event_seq >= 1),
    event_id        TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    resource_id     TEXT NOT NULL,
    journal_seq     BIGINT NOT NULL DEFAULT 0 CHECK (journal_seq >= 0),
    payload_json    TEXT NOT NULL,
    prev_event_hash BYTEA NOT NULL CHECK (octet_length(prev_event_hash) = 32),
    event_hash      BYTEA NOT NULL CHECK (octet_length(event_hash) = 32),
    committed_ns    BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, event_seq),
    UNIQUE (tenant_id, event_id)
);

CREATE INDEX IF NOT EXISTS idx_pg_outbox_events_type
    ON outbox_events(tenant_id, event_type, event_seq);

CREATE TABLE IF NOT EXISTS outbox_consumers (
    tenant_id      TEXT NOT NULL,
    consumer_id    TEXT NOT NULL,
    last_acked_seq BIGINT NOT NULL CHECK (last_acked_seq >= 0),
    updated_ns     BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, consumer_id)
);

CREATE OR REPLACE FUNCTION ledger_prevent_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'ledger: % is append-only; % prohibited', TG_TABLE_NAME, TG_OP
        USING ERRCODE = '23000';
END;
$$;

DROP TRIGGER IF EXISTS trg_journal_entries_immutable ON journal_entries;
CREATE TRIGGER trg_journal_entries_immutable
BEFORE UPDATE OR DELETE ON journal_entries
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_journal_entries_no_truncate ON journal_entries;
CREATE TRIGGER trg_journal_entries_no_truncate
BEFORE TRUNCATE ON journal_entries
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_ledger_postings_immutable ON ledger_postings;
CREATE TRIGGER trg_ledger_postings_immutable
BEFORE UPDATE OR DELETE ON ledger_postings
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_ledger_postings_no_truncate ON ledger_postings;
CREATE TRIGGER trg_ledger_postings_no_truncate
BEFORE TRUNCATE ON ledger_postings
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_fx_conversions_immutable ON fx_conversions;
CREATE TRIGGER trg_fx_conversions_immutable
BEFORE UPDATE OR DELETE ON fx_conversions
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_fx_conversions_no_truncate ON fx_conversions;
CREATE TRIGGER trg_fx_conversions_no_truncate
BEFORE TRUNCATE ON fx_conversions
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_effective_dates_immutable ON journal_entry_effective_dates;
CREATE TRIGGER trg_effective_dates_immutable
BEFORE UPDATE OR DELETE ON journal_entry_effective_dates
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_effective_dates_no_truncate ON journal_entry_effective_dates;
CREATE TRIGGER trg_effective_dates_no_truncate
BEFORE TRUNCATE ON journal_entry_effective_dates
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_schema_watermarks_immutable ON tenant_schema_watermarks;
CREATE TRIGGER trg_schema_watermarks_immutable
BEFORE UPDATE OR DELETE ON tenant_schema_watermarks
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_schema_watermarks_no_truncate ON tenant_schema_watermarks;
CREATE TRIGGER trg_schema_watermarks_no_truncate
BEFORE TRUNCATE ON tenant_schema_watermarks
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_outbox_events_immutable ON outbox_events;
CREATE TRIGGER trg_outbox_events_immutable
BEFORE UPDATE OR DELETE ON outbox_events
FOR EACH ROW EXECUTE FUNCTION ledger_prevent_mutation();

DROP TRIGGER IF EXISTS trg_outbox_events_no_truncate ON outbox_events;
CREATE TRIGGER trg_outbox_events_no_truncate
BEFORE TRUNCATE ON outbox_events
FOR EACH STATEMENT EXECUTE FUNCTION ledger_prevent_mutation();

CREATE OR REPLACE FUNCTION ledger_guard_scheduled_entry_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.status <> 'pending'
        OR NEW.status NOT IN ('posted', 'failed', 'canceled')
        OR NEW.tenant_id <> OLD.tenant_id
        OR NEW.schedule_id <> OLD.schedule_id
        OR NEW.idempotency_key <> OLD.idempotency_key
        OR NEW.currency <> OLD.currency
        OR NEW.legs_json <> OLD.legs_json
        OR NEW.metadata_json <> OLD.metadata_json
        OR NEW.effective_ns <> OLD.effective_ns
        OR NEW.created_ns <> OLD.created_ns
    THEN
        RAISE EXCEPTION 'ledger: scheduled_entries allows only pending -> posted|failed|canceled with immutable payload'
            USING ERRCODE = '23000';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_scheduled_entries_guard_update ON scheduled_entries;
CREATE TRIGGER trg_scheduled_entries_guard_update
BEFORE UPDATE ON scheduled_entries
FOR EACH ROW EXECUTE FUNCTION ledger_guard_scheduled_entry_update();
`
