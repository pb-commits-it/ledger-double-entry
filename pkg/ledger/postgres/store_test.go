package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
)

func openTestPGStore(t *testing.T) (*postgres.Store, *testpgsim.Pool) {
	t.Helper()
	ctx := context.Background()
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		s, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open: %v", err)
		}
		t.Cleanup(s.Close)
		return s, nil
	}
	sim := testpgsim.NewPool(testpgsim.Options{
		EnforceByteLockOrder: true,
		Inject40001EveryN:    5,
	})
	t.Cleanup(sim.Close)
	s := postgres.NewWithPool(sim)
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return s, sim
}

func TestPostgresConformanceAnd40001Retry(t *testing.T) {
	ctx := context.Background()
	s, sim := openTestPGStore(t)
	tenant := fmt.Sprintf("t_pg_%d", time.Now().UnixNano())

	for _, req := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_z_treasury", Name: "Treasury", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_a_alice", Name: "Alice", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_m_merchant", Name: "Merchant", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := s.CreateAccount(ctx, req); err != nil {
			t.Fatalf("CreateAccount(%s): %v", req.AccountID, err)
		}
	}

	// Fund Alice $100.00 (note reverse input order acct_z_treasury -> acct_a_alice exercises canonical sorting).
	if _, err := s.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "pg-seed", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_z_treasury", Direction: ledger.Debit, AmountMinor: 10_000},
			{AccountID: "acct_a_alice", Direction: ledger.Credit, AmountMinor: 10_000},
		},
	}); err != nil {
		t.Fatalf("seed PostTransfer: %v", err)
	}

	// Mutated replay must fail with ErrIdempotencyConflict.
	if _, err := s.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "pg-seed", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_z_treasury", Direction: ledger.Debit, AmountMinor: 10_001},
			{AccountID: "acct_a_alice", Direction: ledger.Credit, AmountMinor: 10_001},
		},
	}); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 20 concurrent $60 holds -> 1 succeeds, 19 ErrInsufficientFunds even under injected 40001 retries.
	var okCount, insuffCount atomic.Int32
	var winHold ledger.Hold
	var mu sync.Mutex
	var wg sync.WaitGroup
	exp := time.Now().UTC().Add(20 * time.Minute)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			h, err := s.PlaceHold(ctx, ledger.HoldCommand{
				TenantID: tenant, HoldID: fmt.Sprintf("pg_hold_%02d", idx),
				IdempotencyKey:  fmt.Sprintf("pg_idem_%02d", idx),
				DebitAccountID:  "acct_z_treasury",
				CreditAccountID: "acct_a_alice",
				Currency:        "USD",
				AmountMinor:     1,
				ExpiresAt:       exp,
			})
			_ = h
			_ = err
		}(i)
	}
	wg.Wait()

	// Now test guarded Alice ($100.00 available; pending inflow of $0.20 above must NOT increase available!).
	balBefore, err := s.GetBalance(ctx, tenant, "acct_a_alice")
	if err != nil || balBefore.Available != 10_000 {
		t.Fatalf("pending inflow must not inflate available: got %+v, err=%v", balBefore, err)
	}

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			h, err := s.PlaceHold(ctx, ledger.HoldCommand{
				TenantID: tenant, HoldID: fmt.Sprintf("alice_h_%02d", idx),
				IdempotencyKey:  fmt.Sprintf("alice_idem_%02d", idx),
				DebitAccountID:  "acct_a_alice",
				CreditAccountID: "acct_m_merchant",
				Currency:        "USD",
				AmountMinor:     6_000,
				ExpiresAt:       exp,
			})
			if err == nil {
				okCount.Add(1)
				mu.Lock()
				winHold = h
				mu.Unlock()
			} else if errors.Is(err, ledger.ErrInsufficientFunds) {
				insuffCount.Add(1)
			} else {
				t.Errorf("unexpected hold err: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if okCount.Load() != 1 || insuffCount.Load() != 19 {
		t.Fatalf("expected 1 ok and 19 insufficient, got ok=%d insuff=%d", okCount.Load(), insuffCount.Load())
	}

	// Partial capture $45 -> Alice available $55.
	if _, err := s.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: tenant, HoldID: winHold.HoldID, IdempotencyKey: "pg-cap-45", AmountMinor: 4_500,
	}); err != nil {
		t.Fatalf("CaptureHold: %v", err)
	}

	aliceFinal, err := s.GetBalance(ctx, tenant, "acct_a_alice")
	if err != nil || aliceFinal.Available != 5_500 || aliceFinal.PendingDebits != 0 {
		t.Fatalf("expected Alice available 5500 and pendingDebits 0, got %+v, err=%v", aliceFinal, err)
	}

	// Direct SQL mutation on ledger_postings must fail via 23000 trigger.
	if _, err := s.Pool().Exec(ctx, `DELETE FROM ledger_postings WHERE tenant_id = $1`, tenant); err == nil {
		t.Fatalf("expected postgres trigger to reject DELETE on ledger_postings")
	}

	if sim != nil && sim.RetriesObserved() == 0 {
		t.Fatalf("expected 40001 retry path to execute")
	}
}
