package chaos_test

import (
	"context"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
)

func TestSweepUntilDrainedAccumulatesBatches(t *testing.T) {
	remaining := 1275
	calls := 0
	total, err := chaos.SweepUntilDrained(context.Background(), 500, func(limit int) (int, error) {
		calls++
		if remaining == 0 {
			return 0, nil
		}
		take := min(remaining, limit)
		remaining -= take
		return take, nil
	})
	if err != nil {
		t.Fatalf("SweepUntilDrained unexpected error: %v", err)
	}
	if total != 1275 {
		t.Fatalf("expected 1275 total swept across batches, got %d", total)
	}
	if calls != 4 {
		t.Fatalf("expected 4 batch calls (500+500+275+0), got %d", calls)
	}
}
