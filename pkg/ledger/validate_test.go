package ledger_test

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func TestCheckedInt64Arithmetic(t *testing.T) {
	if v, err := ledger.CheckedAddInt64(math.MaxInt64-1, 1); err != nil || v != math.MaxInt64 {
		t.Fatalf("expected MaxInt64, got %d, %v", v, err)
	}
	if _, err := ledger.CheckedAddInt64(math.MaxInt64, 1); !errors.Is(err, ledger.ErrAmountOverflow) {
		t.Fatalf("expected overflow on MaxInt64+1, got %v", err)
	}
	if _, err := ledger.CheckedSubInt64(math.MinInt64, 1); !errors.Is(err, ledger.ErrAmountOverflow) {
		t.Fatalf("expected underflow on MinInt64-1, got %v", err)
	}
	if _, err := ledger.CheckedSubInt64(math.MaxInt64, -1); !errors.Is(err, ledger.ErrAmountOverflow) {
		t.Fatalf("expected overflow on MaxInt64-(-1), got %v", err)
	}
}

func TestComputeAccountBalancePendingBuckets(t *testing.T) {
	// Credit-normal customer wallet: $100 posted credit, $35 pending debit outflow, $20 pending credit inflow.
	// Available must subtract pending outflow ($35) and NEVER add pending inflow ($20) => $65 (6500).
	bal, err := ledger.ComputeAccountBalance("t1", "acct_wallet", "USD", ledger.CreditNormal, true, 0, 10_000, 3_500, 2_000)
	if err != nil {
		t.Fatalf("ComputeAccountBalance: %v", err)
	}
	if bal.PostedNormal != 10_000 || bal.PendingOutflow != 3_500 || bal.Available != 6_500 {
		t.Fatalf("unexpected credit-normal balance: %+v", bal)
	}

	// Debit-normal cash vault: $200 posted debit, $50 posted credit ($150 normal), $40 pending credit outflow.
	// Available = 15000 - 4000 = 11000.
	vault, err := ledger.ComputeAccountBalance("t1", "acct_vault", "USD", ledger.DebitNormal, true, 20_000, 5_000, 1_500, 4_000)
	if err != nil {
		t.Fatalf("ComputeAccountBalance vault: %v", err)
	}
	if vault.PostedNormal != 15_000 || vault.PendingOutflow != 4_000 || vault.Available != 11_000 {
		t.Fatalf("unexpected debit-normal balance: %+v", vault)
	}
}

func TestCanonicalUniqueAccountIDsAndFraming(t *testing.T) {
	got := ledger.CanonicalUniqueAccountIDs([]string{"acct_z", "acct_a", "acct_m", "acct_a", "acct_01"})
	want := []string{"acct_01", "acct_a", "acct_m", "acct_z"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// Verify length-prefixed framing prevents boundary shifting collisions.
	c1, _, err := ledger.ValidatePostCommand(ledger.PostCommand{
		TenantID:       "ab",
		IdempotencyKey: "k1",
		Currency:       "USD",
		Legs: []ledger.Leg{
			{AccountID: "x", Direction: ledger.Debit, AmountMinor: 10},
			{AccountID: "y", Direction: ledger.Credit, AmountMinor: 10},
		},
	})
	if err != nil {
		t.Fatalf("c1: %v", err)
	}
	c2 := c1
	c2.TenantID = "a"
	c2.Currency = "BUSD"
	if ledger.ComputeTransferRequestHash(c1) == ledger.ComputeTransferRequestHash(c2) {
		t.Fatalf("expected distinct request hashes for boundary-shifted strings")
	}
}
