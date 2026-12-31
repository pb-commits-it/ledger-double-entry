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

	"github.com/jackc/pgx/v5/pgconn"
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

	if _, err := s.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "pg-seed", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_z_treasury", Direction: ledger.Debit, AmountMinor: 10_000},
			{AccountID: "acct_a_alice", Direction: ledger.Credit, AmountMinor: 10_000},
		},
	}); err != nil {
		t.Fatalf("seed PostTransfer: %v", err)
	}

	if _, err := s.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "pg-seed", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_z_treasury", Direction: ledger.Debit, AmountMinor: 10_001},
			{AccountID: "acct_a_alice", Direction: ledger.Credit, AmountMinor: 10_001},
		},
	}); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// Concurrent idempotency regression check: across 10 warmed rounds of 16 concurrent PlaceHold calls with the SAME
	// Idempotency-Key and empty HoldID, each round must return 1 created and 15 replays (0 errors).
	exp := time.Now().UTC().Add(20 * time.Minute)
	for round := 0; round < 10; round++ {
		var createdSame, replayedSame atomic.Int32
		var wgSame sync.WaitGroup
		startSame := make(chan struct{})
		idemKey := fmt.Sprintf("same-hold-idem-key-%02d", round)
		for i := 0; i < 16; i++ {
			wgSame.Add(1)
			go func() {
				defer wgSame.Done()
				<-startSame
				h, err := s.PlaceHold(ctx, ledger.HoldCommand{
					TenantID:        tenant,
					IdempotencyKey:  idemKey,
					DebitAccountID:  "acct_z_treasury",
					CreditAccountID: "acct_a_alice",
					Currency:        "USD",
					AmountMinor:     25,
					ExpiresAt:       exp,
				})
				if err != nil {
					t.Errorf("round %d concurrent same-key PlaceHold failed: %v", round, err)
					return
				}
				if h.Replayed {
					replayedSame.Add(1)
				} else {
					createdSame.Add(1)
				}
			}()
		}
		close(startSame)
		wgSame.Wait()
		if createdSame.Load() != 1 || replayedSame.Load() != 15 {
			t.Fatalf("round %d: expected 1 created and 15 replayed on concurrent PlaceHold, got created=%d replayed=%d",
				round, createdSame.Load(), replayedSame.Load())
		}
	}

	// Verify pending inflow ($0.25) did not inflate Alice's spendable available balance ($100.00).
	balBefore, err := s.GetBalance(ctx, tenant, "acct_a_alice")
	if err != nil || balBefore.Available != 10_000 {
		t.Fatalf("pending inflow must not inflate available: got %+v, err=%v", balBefore, err)
	}

	// 20 concurrent $60 holds -> 1 succeeds, 19 ErrInsufficientFunds.
	var okCount, insuffCount atomic.Int32
	var winHold ledger.Hold
	var mu sync.Mutex
	var wg sync.WaitGroup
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

	if _, err := s.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: tenant, HoldID: winHold.HoldID, IdempotencyKey: "pg-cap-45", AmountMinor: 4_500,
	}); err != nil {
		t.Fatalf("CaptureHold: %v", err)
	}
	aliceFinal, err := s.GetBalance(ctx, tenant, "acct_a_alice")
	if err != nil || aliceFinal.Available != 5_500 || aliceFinal.PendingDebits != 0 {
		t.Fatalf("expected Alice available 5500 and pendingDebits 0, got %+v, err=%v", aliceFinal, err)
	}

	// VerifyIntegrity must stream entries and postings via a single LEFT JOIN query (avoiding pgx conn busy).
	rec, err := s.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec.Verified || rec.HeadSeq != 2 {
		t.Fatalf("VerifyIntegrity failed: rec=%+v err=%v", rec, err)
	}

	if _, err := s.Pool().Exec(ctx, `DELETE FROM ledger_postings WHERE tenant_id = $1`, tenant); err == nil {
		t.Fatalf("expected postgres trigger to reject DELETE on ledger_postings")
	}
	if sim != nil && sim.RetriesObserved() == 0 {
		t.Fatalf("expected 40001 retry path to execute")
	}
}

func TestPostgresDuplicateJournalEntryConstraintAndDisjointConflicts(t *testing.T) {
	ctx := context.Background()

	// Verify testpgsim reports PostgreSQL's real UNIQUE(tenant_id, entry_id) constraint name
	// first on duplicate journal entry inserts.
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	simStore := postgres.NewWithPool(sim)
	if err := simStore.Migrate(ctx); err != nil {
		t.Fatalf("sim Migrate: %v", err)
	}
	const simTenant = "t_pg_dup_constraint"
	for _, req := range []ledger.CreateAccountReq{
		{TenantID: simTenant, AccountID: "acct_src", Name: "Src", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: simTenant, AccountID: "acct_dst", Name: "Dst", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := simStore.CreateAccount(ctx, req); err != nil {
			t.Fatalf("CreateAccount(%s): %v", req.AccountID, err)
		}
	}
	posted, err := simStore.PostTransfer(ctx, ledger.PostCommand{
		TenantID: simTenant, IdempotencyKey: "dup-check-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_src", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_dst", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil {
		t.Fatalf("seed transfer: %v", err)
	}
	zero32 := make([]byte, 32)
	_, dupErr := sim.Exec(ctx,
		`INSERT INTO journal_entries (tenant_id, seq, entry_id, entry_type, idempotency_key, hold_id, currency, metadata_json, committed_ns, prev_hash, entry_hash)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		simTenant, int64(2), posted.EntryID, ledger.EntryTransfer, "dup-check-1", "", "USD", "{}", time.Now().UTC().UnixNano(), zero32, zero32,
	)
	var pgErr *pgconn.PgError
	if !errors.As(dupErr, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "journal_entries_tenant_id_entry_id_key" {
		t.Fatalf("expected 23505 journal_entries_tenant_id_entry_id_key from testpgsim, got %v", dupErr)
	}

	// Concurrent same-key conflicting writes on disjoint accounts must return ErrIdempotencyConflict,
	// never a raw SQLSTATE 23505 internal error (runs on testpgsim or live PostgreSQL when DATABASE_URL is set).
	s, _ := openTestPGStore(t)
	tenant := fmt.Sprintf("t_pg_disjoint_%d", time.Now().UnixNano())
	for _, req := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_t1", Name: "T1", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_u1", Name: "U1", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_t2", Name: "T2", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_u2", Name: "U2", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := s.CreateAccount(ctx, req); err != nil {
			t.Fatalf("CreateAccount(%s): %v", req.AccountID, err)
		}
	}

	for trial := 0; trial < 25; trial++ {
		idemKey := fmt.Sprintf("disjoint-batch-conflict-%02d", trial)
		start := make(chan struct{})
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for side := 0; side < 2; side++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				src, dst := "acct_t1", "acct_u1"
				amt := int64(100)
				if idx == 1 {
					src, dst = "acct_t2", "acct_u2"
					amt = 200
				}
				_, err := s.PostBatch(ctx, ledger.BatchCommand{
					TenantID: tenant, IdempotencyKey: idemKey,
					Entries: []ledger.BatchEntrySpec{
						{Currency: "USD", Legs: []ledger.Leg{
							{AccountID: src, Direction: ledger.Debit, AmountMinor: amt},
							{AccountID: dst, Direction: ledger.Credit, AmountMinor: amt},
						}},
					},
				})
				errs[idx] = err
			}(side)
		}
		close(start)
		wg.Wait()

		okCnt, conflictCnt := 0, 0
		for _, e := range errs {
			switch {
			case e == nil:
				okCnt++
			case errors.Is(e, ledger.ErrIdempotencyConflict):
				conflictCnt++
			default:
				t.Fatalf("trial %d: unexpected error on disjoint-account conflict race: %v", trial, e)
			}
		}
		if okCnt != 1 || conflictCnt != 1 {
			t.Fatalf("trial %d: expected 1 commit + 1 ErrIdempotencyConflict, got ok=%d conflict=%d errs=%v", trial, okCnt, conflictCnt, errs)
		}
	}

	rec, err := s.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec.Verified || rec.HeadSeq != 25 {
		t.Fatalf("VerifyIntegrity after disjoint conflict races: rec=%+v err=%v", rec, err)
	}
}
