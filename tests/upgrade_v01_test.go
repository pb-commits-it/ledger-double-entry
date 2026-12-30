package tests

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

const v01SQLiteSchemaDDL = `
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
    UNIQUE (tenant_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id     TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    op_type       TEXT NOT NULL,
    request_hash  BLOB NOT NULL CHECK (length(request_hash) = 32),
    response_json TEXT NOT NULL,
    created_ns    INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, idem_key)
);
`

func seedV01SQLiteDatabase(t *testing.T, dbPath, tenant string) {
	t.Helper()
	ctx := context.Background()
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw v0.1 sqlite: %v", err)
	}
	defer raw.Close()

	if _, err := raw.ExecContext(ctx, v01SQLiteSchemaDDL); err != nil {
		t.Fatalf("apply v0.1 DDL: %v", err)
	}
	nowNs := time.Now().UTC().Add(-time.Hour).UnixNano()
	accts := []struct {
		id, name, curr string
		side           int
		nonNeg         int
		pDeb, pCred    int64
	}{
		{"acct_treasury_usd", "Treasury USD", "USD", 1, 0, 100_000, 0},
		{"acct_alice_usd", "Alice USD", "USD", 2, 1, 5_000, 100_000},
		{"acct_bob_usd", "Bob USD", "USD", 2, 1, 0, 5_000},
		{"acct_fx_clearing_usd", "FX Clr USD", "USD", 2, 1, 0, 0},
		{"acct_fx_fee_usd", "FX Fee USD", "USD", 2, 1, 0, 0},
		{"acct_treasury_eur", "Treasury EUR", "EUR", 1, 0, 100_000, 0},
		{"acct_fx_clearing_eur", "FX Clr EUR", "EUR", 2, 1, 0, 90_000},
		{"acct_fx_rounding_eur", "FX Rnd EUR", "EUR", 2, 1, 0, 10_000},
		{"acct_alice_eur", "Alice EUR", "EUR", 2, 1, 0, 0},
	}
	for _, a := range accts {
		if _, err := raw.ExecContext(ctx,
			`INSERT INTO accounts (tenant_id, account_id, name, currency, normal_side, enforce_non_negative, posted_debits, posted_credits, pending_debits, pending_credits, created_ns)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?)`,
			tenant, a.id, a.name, a.curr, a.side, a.nonNeg, a.pDeb, a.pCred, nowNs,
		); err != nil {
			t.Fatalf("insert v0.1 account %s: %v", a.id, err)
		}
	}

	// Commit 3 authentic v0.1 journal entries, including entries whose legacy metadata
	// contains top-level "_fx" and "_effective_at" keys (permitted in v0.1).
	type legacyEntry struct {
		seq   uint64
		idem  string
		curr  string
		meta  string
		legs  []ledger.Leg
		tsOff int64
	}
	entries := []legacyEntry{
		{
			seq: 1, idem: "v01-seed-usd", curr: "USD",
			meta: `{"_fx":"legacy-user-note","memo":"v01_seed"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_treasury_usd", Direction: ledger.Debit, AmountMinor: 100_000},
				{AccountID: "acct_alice_usd", Direction: ledger.Credit, AmountMinor: 100_000},
			},
			tsOff: 1,
		},
		{
			seq: 2, idem: "v01-seed-eur", curr: "EUR",
			meta: `{"_effective_at":"legacy-client-date","source":"v01"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_treasury_eur", Direction: ledger.Debit, AmountMinor: 100_000},
				{AccountID: "acct_fx_clearing_eur", Direction: ledger.Credit, AmountMinor: 90_000},
				{AccountID: "acct_fx_rounding_eur", Direction: ledger.Credit, AmountMinor: 10_000},
			},
			tsOff: 2,
		},
		{
			seq: 3, idem: "v01-xfer-1", curr: "USD",
			meta: `{"_fx":{"custom":1},"_effective_at":"2025-01-01"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 5_000},
				{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 5_000},
			},
			tsOff: 3,
		},
	}

	var prevHash [32]byte
	for _, e := range entries {
		eID := ledger.DeterministicID("jrn", tenant, e.idem)
		cNs := nowNs + e.tsOff*1_000_000
		h := ledger.ComputeEntryHash(e.seq, prevHash, eID, ledger.EntryTransfer, tenant, e.idem, "", e.curr, cNs, []byte(e.meta), e.legs)
		if _, err := raw.ExecContext(ctx,
			`INSERT INTO journal_entries (tenant_id, seq, entry_id, entry_type, idempotency_key, hold_id, currency, metadata_json, committed_ns, prev_hash, entry_hash)
			 VALUES (?, ?, ?, 'transfer', ?, '', ?, ?, ?, ?, ?)`,
			tenant, int64(e.seq), eID, e.idem, e.curr, e.meta, cNs, prevHash[:], h[:],
		); err != nil {
			t.Fatalf("insert v0.1 entry %d: %v", e.seq, err)
		}
		for idx, l := range e.legs {
			if _, err := raw.ExecContext(ctx,
				`INSERT INTO ledger_postings (tenant_id, entry_seq, leg_index, entry_id, account_id, direction, amount_minor)
				 VALUES (?, ?, ?, ?, ?, ?, ?)`,
				tenant, int64(e.seq), idx, eID, l.AccountID, int(l.Direction), l.AmountMinor,
			); err != nil {
				t.Fatalf("insert v0.1 posting: %v", err)
			}
		}
		prevHash = h
	}
	if _, err := raw.ExecContext(ctx,
		`INSERT INTO tenant_heads (tenant_id, last_seq, last_hash) VALUES (?, ?, ?)`,
		tenant, int64(len(entries)), prevHash[:],
	); err != nil {
		t.Fatalf("insert v0.1 tenant_heads: %v", err)
	}
}

func seedV01PostgresRows(t *testing.T, pool postgres.Pool, tenant string) {
	t.Helper()
	ctx := context.Background()
	nowNs := time.Now().UTC().Add(-time.Hour).UnixNano()
	zeroHash := make([]byte, 32)
	if _, err := pool.Exec(ctx, `INSERT INTO tenant_heads (tenant_id, last_seq, last_hash) VALUES ($1, 0, $2) ON CONFLICT (tenant_id) DO NOTHING`, tenant, zeroHash); err != nil {
		t.Fatalf("pg v0.1 tenant_heads init: %v", err)
	}
	accts := []struct {
		id, name, curr string
		side           int
		nonNeg         bool
		pDeb, pCred    int64
	}{
		{"acct_treasury_usd", "Treasury USD", "USD", 1, false, 100_000, 0},
		{"acct_alice_usd", "Alice USD", "USD", 2, true, 5_000, 100_000},
		{"acct_bob_usd", "Bob USD", "USD", 2, true, 0, 5_000},
		{"acct_fx_clearing_usd", "FX Clr USD", "USD", 2, true, 0, 0},
		{"acct_fx_fee_usd", "FX Fee USD", "USD", 2, true, 0, 0},
		{"acct_treasury_eur", "Treasury EUR", "EUR", 1, false, 100_000, 0},
		{"acct_fx_clearing_eur", "FX Clr EUR", "EUR", 2, true, 0, 90_000},
		{"acct_fx_rounding_eur", "FX Rnd EUR", "EUR", 2, true, 0, 10_000},
		{"acct_alice_eur", "Alice EUR", "EUR", 2, true, 0, 0},
	}
	for _, a := range accts {
		if _, err := pool.Exec(ctx,
			`INSERT INTO accounts (tenant_id, account_id, name, currency, normal_side, enforce_non_negative, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			tenant, a.id, a.name, a.curr, a.side, a.nonNeg, nowNs,
		); err != nil {
			t.Fatalf("pg v0.1 account %s: %v", a.id, err)
		}
		if a.pDeb != 0 || a.pCred != 0 {
			if _, err := pool.Exec(ctx,
				`UPDATE accounts SET posted_debits = $1, posted_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
				a.pDeb, a.pCred, tenant, a.id,
			); err != nil {
				t.Fatalf("pg v0.1 account balance %s: %v", a.id, err)
			}
		}
	}

	type legacyEntry struct {
		seq   uint64
		idem  string
		curr  string
		meta  string
		legs  []ledger.Leg
		tsOff int64
	}
	entries := []legacyEntry{
		{
			seq: 1, idem: "v01-seed-usd", curr: "USD",
			meta: `{"_fx":"legacy-user-note","memo":"v01_seed"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_treasury_usd", Direction: ledger.Debit, AmountMinor: 100_000},
				{AccountID: "acct_alice_usd", Direction: ledger.Credit, AmountMinor: 100_000},
			},
			tsOff: 1,
		},
		{
			seq: 2, idem: "v01-seed-eur", curr: "EUR",
			meta: `{"_effective_at":"legacy-client-date","source":"v01"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_treasury_eur", Direction: ledger.Debit, AmountMinor: 100_000},
				{AccountID: "acct_fx_clearing_eur", Direction: ledger.Credit, AmountMinor: 90_000},
				{AccountID: "acct_fx_rounding_eur", Direction: ledger.Credit, AmountMinor: 10_000},
			},
			tsOff: 2,
		},
		{
			seq: 3, idem: "v01-xfer-1", curr: "USD",
			meta: `{"_fx":{"custom":1},"_effective_at":"2025-01-01"}`,
			legs: []ledger.Leg{
				{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 5_000},
				{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 5_000},
			},
			tsOff: 3,
		},
	}

	var prevHash [32]byte
	for _, e := range entries {
		eID := ledger.DeterministicID("jrn", tenant, e.idem)
		cNs := nowNs + e.tsOff*1_000_000
		h := ledger.ComputeEntryHash(e.seq, prevHash, eID, ledger.EntryTransfer, tenant, e.idem, "", e.curr, cNs, []byte(e.meta), e.legs)
		if _, err := pool.Exec(ctx,
			`INSERT INTO journal_entries (tenant_id, seq, entry_id, entry_type, idempotency_key, hold_id, currency, metadata_json, committed_ns, prev_hash, entry_hash)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
			tenant, int64(e.seq), eID, ledger.EntryTransfer, e.idem, "", e.curr, e.meta, cNs, prevHash[:], h[:],
		); err != nil {
			t.Fatalf("pg v0.1 entry %d: %v", e.seq, err)
		}
		for idx, l := range e.legs {
			if _, err := pool.Exec(ctx,
				`INSERT INTO ledger_postings (tenant_id, entry_seq, leg_index, entry_id, account_id, direction, amount_minor)
				 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
				tenant, int64(e.seq), idx, eID, l.AccountID, int(l.Direction), l.AmountMinor,
			); err != nil {
				t.Fatalf("pg v0.1 posting: %v", err)
			}
		}
		prevHash = h
	}
	if _, err := pool.Exec(ctx,
		`UPDATE tenant_heads SET last_seq = $1, last_hash = $2 WHERE tenant_id = $3`,
		int64(len(entries)), prevHash[:], tenant,
	); err != nil {
		t.Fatalf("pg v0.1 head update: %v", err)
	}
}

type upgradeV01Engine interface {
	ledger.Engine
	ledger.FXEngine
	ledger.BatchEngine
	ledger.ScheduleEngine
	ledger.OutboxEngine
}

func runV01UpgradeChecks(t *testing.T, name string, eng upgradeV01Engine, tenant string) {
	t.Helper()
	ctx := context.Background()

	// Pre-existing v0.1 entries (including legacy "_fx" and "_effective_at" metadata keys) MUST verify cleanly.
	rec0, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec0.Verified || rec0.HeadSeq != 3 {
		t.Fatalf("[%s] v0.1 baseline VerifyIntegrity failed: rec=%+v err=%v", name, rec0, err)
	}

	// Execute a v0.2 FX conversion directly for the upgraded v0.1 tenant without calling CreateAccount.
	conv, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID:                tenant,
		IdempotencyKey:          "v02-fx-after-upgrade",
		SourceAccountID:         "acct_alice_usd",
		SourceClearingAccountID: "acct_fx_clearing_usd",
		FeeAccountID:            "acct_fx_fee_usd",
		DestClearingAccountID:   "acct_fx_clearing_eur",
		DestAccountID:           "acct_alice_eur",
		RoundingAccountID:       "acct_fx_rounding_eur",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       1_010,
		FeeMinor:                10,
		RateNum:                 92,
		RateDen:                 100,
		RoundingMode:            ledger.RoundingHalfEven,
	})
	if err != nil {
		t.Fatalf("[%s] ConvertFX after v0.1 upgrade: %v", name, err)
	}
	if conv.SourceEntry.Seq != 4 || conv.DestEntry.Seq != 5 || conv.DestAmountMinor != 920 {
		t.Fatalf("[%s] unexpected post-upgrade FX conversion: %+v", name, conv)
	}

	// Effective-dated transfer + atomic batch + scheduled entry lifecycle on upgraded v0.1 tenant.
	eff := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "v02-eff-after-upgrade", Currency: "USD", EffectiveAt: &eff,
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 100},
		},
	}); err != nil {
		t.Fatalf("[%s] effective-dated PostTransfer after upgrade: %v", name, err)
	}
	if _, err := eng.PostBatch(ctx, ledger.BatchCommand{
		TenantID: tenant, IdempotencyKey: "v02-batch-after-upgrade",
		Entries: []ledger.BatchEntrySpec{
			{Currency: "USD", EffectiveAt: &eff, Legs: []ledger.Leg{
				{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 50},
				{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 50},
			}},
		},
	}); err != nil {
		t.Fatalf("[%s] PostBatch after upgrade: %v", name, err)
	}
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "v02_sch_upgrade", IdempotencyKey: "v02-sch-upgrade",
		Currency: "USD", EffectiveAt: time.Now().UTC().Add(-time.Minute),
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 25},
			{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 25},
		},
	}); err != nil {
		t.Fatalf("[%s] ScheduleEntry after upgrade: %v", name, err)
	}
	if m, err := eng.MaterializeScheduledEntries(ctx, tenant, time.Now().UTC(), 10); err != nil || m.Posted != 1 {
		t.Fatalf("[%s] MaterializeScheduledEntries after upgrade: m=%+v err=%v", name, m, err)
	}

	// PlaceHold + CaptureHold on upgraded v0.1 tenant without calling CreateAccount.
	h, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: tenant, HoldID: "v02_h_upgrade", IdempotencyKey: "v02-hold-upgrade",
		DebitAccountID: "acct_alice_usd", CreditAccountID: "acct_bob_usd",
		Currency: "USD", AmountMinor: 100, ExpiresAt: time.Now().UTC().Add(10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("[%s] PlaceHold after upgrade: %v", name, err)
	}
	if _, err := eng.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: tenant, HoldID: h.HoldID, IdempotencyKey: "v02-cap-upgrade", AmountMinor: 75,
	}); err != nil {
		t.Fatalf("[%s] CaptureHold after upgrade: %v", name, err)
	}

	obPage, err := eng.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: tenant, Limit: 100})
	if err != nil || len(obPage.Events) != 7 || obPage.HeadEventSeq != 7 {
		t.Fatalf("[%s] ReadOutbox after v0.1 upgrade: page=%+v err=%v", name, obPage, err)
	}

	rec1, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec1.Verified || rec1.HeadSeq != 9 || rec1.OutboxEventsChecked != 7 {
		t.Fatalf("[%s] post-upgrade VerifyIntegrity failed: rec=%+v err=%v", name, rec1, err)
	}
}

func TestUpgradeFromV01Database(t *testing.T) {
	ctx := context.Background()

	// 1. SQLite file upgraded from authentic v0.1 6-table schema (Migrate backfill + lazy-init fallback).
	dbPath := filepath.Join(t.TempDir(), "v01_upgrade.db")
	seedV01SQLiteDatabase(t, dbPath, "t_v01_sq")
	sq, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open upgraded v0.1 DB: %v", err)
	}
	defer sq.Close()
	runV01UpgradeChecks(t, "sqlite-v01-upgrade", sq, "t_v01_sq")

	// Lazy-init fallback: simulate a second v0.1 tenant missing its tenant_outbox_heads row
	// (no Migrate() re-run and no CreateAccount() call) and verify PostTransfer succeeds cleanly.
	dbLazyPath := filepath.Join(t.TempDir(), "v01_lazy.db")
	seedV01SQLiteDatabase(t, dbLazyPath, "t_v01_sq_lazy")
	sqLazy, err := sqlite.Open(ctx, dbLazyPath)
	if err != nil {
		t.Fatalf("sqlite.Open lazy DB: %v", err)
	}
	defer sqLazy.Close()
	if _, err := sqLazy.DB().ExecContext(ctx, `DELETE FROM tenant_outbox_heads WHERE tenant_id = 't_v01_sq_lazy'`); err != nil {
		t.Fatalf("delete sqlite outbox head for lazy test: %v", err)
	}
	if _, err := sqLazy.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_v01_sq_lazy", IdempotencyKey: "lazy-xfer-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 10},
			{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 10},
		},
	}); err != nil {
		t.Fatalf("SQLite lazy outbox init PostTransfer failed: %v", err)
	}
	if rec, err := sqLazy.VerifyIntegrity(ctx, "t_v01_sq_lazy"); err != nil || !rec.Verified || rec.OutboxEventsChecked != 1 {
		t.Fatalf("SQLite lazy outbox VerifyIntegrity failed: %+v err=%v", rec, err)
	}

	// 2. testpgsim upgraded from v0.1 state (Migrate backfill + lazy-init fallback).
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	seedV01PostgresRows(t, sim, "t_v01_sim")
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate on v0.1 state: %v", err)
	}
	runV01UpgradeChecks(t, "testpgsim-v01-upgrade", pgSim, "t_v01_sim")

	seedV01PostgresRows(t, sim, "t_v01_sim_lazy")
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate for lazy tenant: %v", err)
	}
	if _, err := sim.Exec(ctx, `DELETE FROM tenant_outbox_heads WHERE tenant_id = $1`, "t_v01_sim_lazy"); err != nil {
		t.Fatalf("delete sim outbox head: %v", err)
	}
	if _, err := pgSim.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_v01_sim_lazy", IdempotencyKey: "sim-lazy-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 10},
			{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 10},
		},
	}); err != nil {
		t.Fatalf("testpgsim lazy outbox init PostTransfer failed: %v", err)
	}
	if rec, err := pgSim.VerifyIntegrity(ctx, "t_v01_sim_lazy"); err != nil || !rec.Verified || rec.OutboxEventsChecked != 1 {
		t.Fatalf("testpgsim lazy outbox VerifyIntegrity failed: %+v err=%v", rec, err)
	}

	// 3. Live PostgreSQL when DATABASE_URL is configured (Migrate backfill + lazy-init fallback).
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_v01_live_%d", time.Now().UnixNano())
		seedV01PostgresRows(t, live.Pool(), tenant)
		if err := live.Migrate(ctx); err != nil {
			t.Fatalf("live.Migrate after v0.1 seed: %v", err)
		}
		runV01UpgradeChecks(t, "live-postgres-v01-upgrade", live, tenant)

		lazyTenant := fmt.Sprintf("t_v01_live_lazy_%d", time.Now().UnixNano())
		seedV01PostgresRows(t, live.Pool(), lazyTenant)
		if err := live.Migrate(ctx); err != nil {
			t.Fatalf("live.Migrate for lazy tenant: %v", err)
		}
		if _, err := live.Pool().Exec(ctx, `DELETE FROM tenant_outbox_heads WHERE tenant_id = $1`, lazyTenant); err != nil {
			t.Fatalf("delete live outbox head for lazy test: %v", err)
		}
		// Exercises Level-4 lazy INSERT ... ON CONFLICT DO NOTHING without CreateAccount()!
		if _, err := live.PostTransfer(ctx, ledger.PostCommand{
			TenantID: lazyTenant, IdempotencyKey: "live-lazy-1", Currency: "USD",
			Legs: []ledger.Leg{
				{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 10},
				{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 10},
			},
		}); err != nil {
			t.Fatalf("live PG lazy outbox init PostTransfer failed: %v", err)
		}
		if rec, err := live.VerifyIntegrity(ctx, lazyTenant); err != nil || !rec.Verified || rec.OutboxEventsChecked != 1 {
			t.Fatalf("live PG lazy outbox VerifyIntegrity failed: %+v err=%v", rec, err)
		}
	}
}
