package sqlite_test

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func openTestStore(t *testing.T) *sqlite.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "ledger.db")
	store, err := sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func seedWalletAndTreasury(t *testing.T, s *sqlite.Store, tenant string, fundMinor int64) {
	t.Helper()
	ctx := context.Background()
	for _, req := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_treasury", Name: "Platform Treasury Cash", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice", Name: "Alice Customer Wallet", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_bob", Name: "Bob Customer Wallet", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := s.CreateAccount(ctx, req); err != nil {
			t.Fatalf("CreateAccount(%s): %v", req.AccountID, err)
		}
	}
	if fundMinor > 0 {
		if _, err := s.PostTransfer(ctx, ledger.PostCommand{
			TenantID: tenant, IdempotencyKey: "seed-alice", Currency: "USD",
			Legs: []ledger.Leg{
				{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: fundMinor},
				{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: fundMinor},
			},
		}); err != nil {
			t.Fatalf("seed PostTransfer: %v", err)
		}
	}
}

func TestConservationAndValidation(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	seedWalletAndTreasury(t, s, "t1", 10_000)

	// 1. Unbalanced legs must fail.
	_, err := s.PostTransfer(ctx, ledger.PostCommand{
		TenantID:       "t1",
		IdempotencyKey: "unbalanced-1",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 1_000},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 999},
		},
	})
	if !errors.Is(err, ledger.ErrUnbalancedEntry) {
		t.Fatalf("expected ErrUnbalancedEntry, got %v", err)
	}

	// 2. Non-positive amount_minor must fail.
	_, err = s.PostTransfer(ctx, ledger.PostCommand{
		TenantID:       "t1",
		IdempotencyKey: "zero-leg",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 0},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 0},
		},
	})
	if !errors.Is(err, ledger.ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount, got %v", err)
	}

	// 3. Signed int64 overflow in leg summation must fail cleanly.
	_, err = s.PostTransfer(ctx, ledger.PostCommand{
		TenantID:       "t1",
		IdempotencyKey: "overflow-leg",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: math.MaxInt64 - 5},
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: 10},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: math.MaxInt64 - 5},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 10},
		},
	})
	if !errors.Is(err, ledger.ErrAmountOverflow) {
		t.Fatalf("expected ErrAmountOverflow, got %v", err)
	}

	// 4. Duplicate-account multi-leg overdraft attempt ($60 + $50 > $100) must fail.
	_, err = s.PostTransfer(ctx, ledger.PostCommand{
		TenantID:       "t1",
		IdempotencyKey: "dup-overdraft",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 6_000},
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 5_000},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 11_000},
		},
	})
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
}

func TestIdempotencyAndImmutabilityTriggers(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	seedWalletAndTreasury(t, s, "t1", 10_000)

	cmd := ledger.PostCommand{
		TenantID:       "t1",
		IdempotencyKey: "pay-42",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 2_500},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 2_500},
		},
		MetadataJSON: []byte(`{"invoice":"inv_42"}`),
	}

	first, err := s.PostTransfer(ctx, cmd)
	if err != nil {
		t.Fatalf("first PostTransfer: %v", err)
	}
	if first.Replayed {
		t.Fatalf("expected first.Replayed == false")
	}

	// Exact replay returns identical EntryID without double-debiting Alice.
	replay, err := s.PostTransfer(ctx, cmd)
	if err != nil {
		t.Fatalf("replay PostTransfer: %v", err)
	}
	if !replay.Replayed || replay.EntryID != first.EntryID {
		t.Fatalf("mismatch on replay: got %+v, want EntryID=%s Replayed=true", replay, first.EntryID)
	}

	aliceBal, err := s.GetBalance(ctx, "t1", "acct_alice")
	if err != nil {
		t.Fatalf("GetBalance alice: %v", err)
	}
	if aliceBal.Available != 7_500 {
		t.Fatalf("expected Alice available 7500, got %d", aliceBal.Available)
	}

	// Mutated replay with same Idempotency-Key must return ErrIdempotencyConflict.
	mutated := cmd
	mutated.Legs = []ledger.Leg{
		{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 2_600},
		{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 2_600},
	}
	if _, err := s.PostTransfer(ctx, mutated); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict on mutated replay, got %v", err)
	}

	// Direct SQL UPDATE and DELETE on ledger_postings and journal_entries must be rejected by trigger.
	if s.DB() == nil {
		t.Fatalf("expected open *sql.DB")
	}
	if _, err := s.DB().ExecContext(ctx, `UPDATE ledger_postings SET amount_minor = 1`); err == nil {
		t.Fatalf("expected SQLite trigger to reject UPDATE on ledger_postings")
	}
	if _, err := s.DB().ExecContext(ctx, `DELETE FROM ledger_postings`); err == nil {
		t.Fatalf("expected SQLite trigger to reject DELETE on ledger_postings")
	}
	if _, err := s.DB().ExecContext(ctx, `UPDATE journal_entries SET currency = 'EUR'`); err == nil {
		t.Fatalf("expected SQLite trigger to reject UPDATE on journal_entries")
	}
	if _, err := s.DB().ExecContext(ctx, `DELETE FROM journal_entries`); err == nil {
		t.Fatalf("expected SQLite trigger to reject DELETE on journal_entries")
	}
}

func TestSQLiteInMemoryAndEmptyDSNNoHang(t *testing.T) {
	for _, dsn := range []string{":memory:", ""} {
		ctx := context.Background()
		s, err := sqlite.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("sqlite.Open(%q): %v", dsn, err)
		}
		seedWalletAndTreasury(t, s, "t_mem", 5_000)
		bal, err := s.GetBalance(ctx, "t_mem", "acct_alice")
		if err != nil || bal.Available != 5_000 {
			t.Fatalf("GetBalance(%q) got %+v, err=%v", dsn, bal, err)
		}
		rec, err := s.VerifyIntegrity(ctx, "t_mem")
		if err != nil || !rec.Verified {
			t.Fatalf("VerifyIntegrity(%q) got %+v, err=%v", dsn, rec, err)
		}
		_ = s.Close()
	}
}
