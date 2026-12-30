package tests

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func setupHoldEngine(t *testing.T, initialCents int64) (ledger.Engine, func()) {
	t.Helper()
	ctx := context.Background()
	s, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "holds.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	mustCreate := func(id string, side ledger.NormalSide, nonNeg bool) {
		if _, err := s.CreateAccount(ctx, ledger.CreateAccountReq{
			TenantID: "t_holds", AccountID: id, Name: id, Currency: "USD",
			NormalSide: side, EnforceNonNegative: nonNeg,
		}); err != nil {
			t.Fatalf("CreateAccount(%s): %v", id, err)
		}
	}
	mustCreate("acct_treasury", ledger.DebitNormal, false)
	mustCreate("acct_cardholder", ledger.CreditNormal, true)
	mustCreate("acct_merchant", ledger.CreditNormal, true)
	if initialCents > 0 {
		if _, err := s.PostTransfer(ctx, ledger.PostCommand{
			TenantID: "t_holds", IdempotencyKey: "fund-cardholder", Currency: "USD",
			Legs: []ledger.Leg{
				{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: initialCents},
				{AccountID: "acct_cardholder", Direction: ledger.Credit, AmountMinor: initialCents},
			},
		}); err != nil {
			t.Fatalf("fund PostTransfer: %v", err)
		}
	}
	return s, func() { _ = s.Close() }
}

func TestConcurrentHoldsAndPartialCaptureNoLeak(t *testing.T) {
	ctx := context.Background()
	eng, cleanup := setupHoldEngine(t, 10_000) // $100.00
	defer cleanup()

	const workers = 20
	var succeeded, insufficient atomic.Int32
	var winningHold ledger.Hold
	var winMu sync.Mutex
	start := make(chan struct{})
	var wg sync.WaitGroup
	expires := time.Now().UTC().Add(30 * time.Minute)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			h, err := eng.PlaceHold(ctx, ledger.HoldCommand{
				TenantID: "t_holds", HoldID: fmt.Sprintf("hold_%02d", idx),
				IdempotencyKey: fmt.Sprintf("idem_hold_%02d", idx),
				DebitAccountID: "acct_cardholder", CreditAccountID: "acct_merchant",
				Currency: "USD", AmountMinor: 6_000, ExpiresAt: expires,
			})
			if err == nil {
				succeeded.Add(1)
				winMu.Lock()
				winningHold = h
				winMu.Unlock()
				return
			}
			if errors.Is(err, ledger.ErrInsufficientFunds) {
				insufficient.Add(1)
				return
			}
			t.Errorf("worker %d unexpected error: %v", idx, err)
		}(i)
	}
	close(start)
	wg.Wait()

	if succeeded.Load() != 1 || insufficient.Load() != 19 {
		t.Fatalf("expected 1 winning hold and 19 insufficient funds, got ok=%d insuff=%d",
			succeeded.Load(), insufficient.Load())
	}

	midBal, err := eng.GetBalance(ctx, "t_holds", "acct_cardholder")
	if err != nil {
		t.Fatalf("GetBalance mid: %v", err)
	}
	if midBal.PostedNormal != 10_000 || midBal.PendingOutflow != 6_000 || midBal.Available != 4_000 {
		t.Fatalf("expected $100 posted / $60 pending / $40 available, got %+v", midBal)
	}

	if _, err := eng.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: "t_holds", HoldID: winningHold.HoldID, IdempotencyKey: "cap-too-high", AmountMinor: 6_001,
	}); !errors.Is(err, ledger.ErrCaptureExceedsHold) {
		t.Fatalf("expected ErrCaptureExceedsHold, got %v", err)
	}

	capEntry, err := eng.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: "t_holds", HoldID: winningHold.HoldID, IdempotencyKey: "cap-45", AmountMinor: 4_500,
	})
	if err != nil || capEntry.EntryType != ledger.EntryHoldCapture || len(capEntry.Legs) != 2 {
		t.Fatalf("CaptureHold($45) got %+v, err=%v", capEntry, err)
	}

	capReplay, err := eng.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: "t_holds", HoldID: winningHold.HoldID, IdempotencyKey: "cap-45", AmountMinor: 4_500,
	})
	if err != nil || !capReplay.Replayed || capReplay.EntryID != capEntry.EntryID {
		t.Fatalf("expected idempotent capture replay, got %+v, err=%v", capReplay, err)
	}

	cardBal, err := eng.GetBalance(ctx, "t_holds", "acct_cardholder")
	if err != nil || cardBal.Available != 5_500 || cardBal.PendingDebits != 0 || cardBal.PendingCredits != 0 {
		t.Fatalf("expected $55.00 available and 0 pending cents, got %+v, err=%v", cardBal, err)
	}
	merchBal, err := eng.GetBalance(ctx, "t_holds", "acct_merchant")
	if err != nil || merchBal.Available != 4_500 || merchBal.PendingDebits != 0 || merchBal.PendingCredits != 0 {
		t.Fatalf("expected merchant $45.00 available and 0 pending cents, got %+v, err=%v", merchBal, err)
	}
}

func TestVoidHoldAndDeterministicExpirySweep(t *testing.T) {
	ctx := context.Background()
	eng, cleanup := setupHoldEngine(t, 10_000)
	defer cleanup()

	t0 := time.Now().UTC()
	h1, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: "t_holds", HoldID: "hold_void_1", IdempotencyKey: "idem_void_1",
		DebitAccountID: "acct_cardholder", CreditAccountID: "acct_merchant",
		Currency: "USD", AmountMinor: 3_000, ExpiresAt: t0.Add(15 * time.Minute),
	})
	if err != nil {
		t.Fatalf("PlaceHold h1: %v", err)
	}

	// Wall-clock clamp regression check: passing a far-future asOf must not prematurely sweep unexpired h1.
	premature, err := eng.SweepExpiredHolds(ctx, t0.Add(48*time.Hour), 50)
	if err != nil || premature != 0 {
		t.Fatalf("expected 0 premature sweeps for future asOf, got swept=%d err=%v", premature, err)
	}

	if _, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: "t_holds", HoldID: "hold_exp_1", IdempotencyKey: "idem_exp_1",
		DebitAccountID: "acct_cardholder", CreditAccountID: "acct_merchant",
		Currency: "USD", AmountMinor: 2_500, ExpiresAt: time.Now().UTC().Add(20 * time.Millisecond),
	}); err != nil {
		t.Fatalf("PlaceHold h2: %v", err)
	}

	voidEntry, err := eng.VoidHold(ctx, "t_holds", h1.HoldID, "void-key-1")
	if err != nil || voidEntry.EntryType != ledger.EntryHoldVoid {
		t.Fatalf("VoidHold got %+v, err=%v", voidEntry, err)
	}

	time.Sleep(30 * time.Millisecond)
	swept, err := eng.SweepExpiredHolds(ctx, time.Now().UTC(), 50)
	if err != nil || swept != 1 {
		t.Fatalf("expected 1 swept hold, got swept=%d err=%v", swept, err)
	}
	swept2, err := eng.SweepExpiredHolds(ctx, time.Now().UTC(), 50)
	if err != nil || swept2 != 0 {
		t.Fatalf("expected 0 swept on repeat, got swept=%d err=%v", swept2, err)
	}

	bal, err := eng.GetBalance(ctx, "t_holds", "acct_cardholder")
	if err != nil || bal.Available != 10_000 || bal.PendingDebits != 0 || bal.PendingCredits != 0 {
		t.Fatalf("expected full $100.00 restored and 0 pending cents, got %+v, err=%v", bal, err)
	}
}
