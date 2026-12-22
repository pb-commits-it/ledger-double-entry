package tests

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func runSymmetricOpposingTransfers(t *testing.T, label string, eng ledger.Engine, totalTxns int) {
	t.Helper()
	ctx := context.Background()
	tenant := "t_sym_" + label

	mustAcct := func(id string, side ledger.NormalSide, nonNeg bool) {
		if _, err := eng.CreateAccount(ctx, ledger.CreateAccountReq{
			TenantID: tenant, AccountID: id, Name: id, Currency: "USD",
			NormalSide: side, EnforceNonNegative: nonNeg,
		}); err != nil {
			t.Fatalf("[%s] CreateAccount(%s): %v", label, id, err)
		}
	}
	mustAcct("acct_treasury", ledger.DebitNormal, false)
	mustAcct("acct_A", ledger.CreditNormal, true)
	mustAcct("acct_B", ledger.CreditNormal, true)

	const seedEach int64 = 50_000_000 // $500,000.00 each so 10k transfers never starve
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "seed-AB", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: seedEach * 2},
			{AccountID: "acct_A", Direction: ledger.Credit, AmountMinor: seedEach},
			{AccountID: "acct_B", Direction: ledger.Credit, AmountMinor: seedEach},
		},
	}); err != nil {
		t.Fatalf("[%s] seed PostTransfer: %v", label, err)
	}

	const workers = 64
	jobs := make(chan int, totalTxns)
	for i := 0; i < totalTxns; i++ {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				from, to := "acct_A", "acct_B"
				if idx%2 == 1 {
					from, to = "acct_B", "acct_A"
				}
				amt := int64((idx % 7) + 1)
				_, err := eng.PostTransfer(ctx, ledger.PostCommand{
					TenantID:       tenant,
					IdempotencyKey: fmt.Sprintf("sym-%s-%06d", label, idx),
					Currency:       "USD",
					Legs: []ledger.Leg{
						{AccountID: from, Direction: ledger.Debit, AmountMinor: amt},
						{AccountID: to, Direction: ledger.Credit, AmountMinor: amt},
					},
				})
				if err != nil {
					select {
					case errCh <- fmt.Errorf("txn %d (%s->%s): %w", idx, from, to, err):
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	if err, ok := <-errCh; ok {
		t.Fatalf("[%s] symmetric concurrency failure: %v", label, err)
	}

	balA, err := eng.GetBalance(ctx, tenant, "acct_A")
	if err != nil {
		t.Fatalf("[%s] GetBalance A: %v", label, err)
	}
	balB, err := eng.GetBalance(ctx, tenant, "acct_B")
	if err != nil {
		t.Fatalf("[%s] GetBalance B: %v", label, err)
	}
	sumAB, err := ledger.CheckedAddInt64(balA.Available, balB.Available)
	if err != nil {
		t.Fatalf("[%s] CheckedAddInt64: %v", label, err)
	}
	if sumAB != seedEach*2 {
		t.Fatalf("[%s] conservation drift: A=%d B=%d sum=%d want=%d",
			label, balA.Available, balB.Available, sumAB, seedEach*2)
	}
}

func TestDeadlockSymmetrySQLiteAndPostgres(t *testing.T) {
	ctx := context.Background()

	// 1. Live SQLite WAL 64-goroutine x 10,000 opposing transfers.
	sqStore, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "sym.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer sqStore.Close()
	runSymmetricOpposingTransfers(t, "sqlite", sqStore, 10_000)

	// 2. Live PostgreSQL 14-17 when DATABASE_URL is set (CI), PLUS deterministic
	// lock-order + 40001 serialization-abort simulator locally & in CI.
	simPool := testpgsim.NewPool(testpgsim.Options{
		EnforceByteLockOrder: true,
		Inject40001EveryN:    17,
	})
	defer simPool.Close()
	pgSimStore := postgres.NewWithPool(simPool)
	if err := pgSimStore.Migrate(ctx); err != nil {
		t.Fatalf("pgSimStore.Migrate: %v", err)
	}
	runSymmetricOpposingTransfers(t, "pg_sim_40001", pgSimStore, 10_000)
	if simPool.RetriesObserved() == 0 {
		t.Fatalf("expected simulated 40001 serialization aborts to trigger transparent retries")
	}

	if dbURL := os.Getenv("DATABASE_URL"); dbURL != "" {
		livePG, err := postgres.Open(ctx, dbURL)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer livePG.Close()
		runSymmetricOpposingTransfers(t, "pg_live", livePG, 10_000)
	}
}
