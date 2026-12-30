package ledger

import (
	"errors"
	"testing"
	"time"
)

func TestBatchAndScheduleValidationAndRequestHashes(t *testing.T) {
	t.Parallel()

	// Batch size bounds: 0 and 101 rejected.
	if _, _, _, err := ValidateBatchCommand(BatchCommand{
		TenantID: "t1", IdempotencyKey: "b0", Entries: nil,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for 0 batch entries, got %v", err)
	}
	tooMany := make([]BatchEntrySpec, MaxBatchEntries+1)
	for i := range tooMany {
		tooMany[i] = BatchEntrySpec{
			Currency: "USD",
			Legs: []Leg{
				{AccountID: "a", Direction: Debit, AmountMinor: 1},
				{AccountID: "b", Direction: Credit, AmountMinor: 1},
			},
		}
	}
	if _, _, _, err := ValidateBatchCommand(BatchCommand{
		TenantID: "t1", IdempotencyKey: "b101", Entries: tooMany,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for 101 batch entries, got %v", err)
	}

	// EffectiveAt out-of-range year rejection (1600, 2300).
	for _, ts := range []time.Time{
		time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC),
	} {
		if _, err := ValidateEffectiveAt(ts); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for out-of-range effective_at %v, got %v", ts, err)
		}
	}

	// Unconditional reserved metadata rejection even when EffectiveAt == nil.
	for _, rawMeta := range []string{`{"_effective_at":"2026-01-01T00:00:00Z"}`, `{"_fx":{}}`} {
		if _, _, _, err := ValidateBatchCommand(BatchCommand{
			TenantID: "t1", IdempotencyKey: "b-res",
			Entries: []BatchEntrySpec{{
				Currency: "USD",
				Legs: []Leg{
					{AccountID: "a", Direction: Debit, AmountMinor: 10},
					{AccountID: "b", Direction: Credit, AmountMinor: 10},
				},
				MetadataJSON: []byte(rawMeta),
			}},
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected PostBatch to reject reserved key %s, got %v", rawMeta, err)
		}
		if _, _, err := ValidateScheduledEntryCommand(ScheduledEntryCommand{
			TenantID: "t1", IdempotencyKey: "s-res", Currency: "USD",
			EffectiveAt: time.Now().UTC(),
			Legs: []Leg{
				{AccountID: "a", Direction: Debit, AmountMinor: 10},
				{AccountID: "b", Direction: Credit, AmountMinor: 10},
			},
			MetadataJSON: []byte(rawMeta),
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ScheduleEntry to reject reserved key %s, got %v", rawMeta, err)
		}
	}

	// v0.1 request hash identity when EffectiveAt == nil vs distinct hash when EffectiveAt != nil.
	basePost := PostCommand{
		TenantID: "t1", IdempotencyKey: "k1", Currency: "USD",
		Legs: []Leg{
			{AccountID: "a", Direction: Debit, AmountMinor: 500},
			{AccountID: "b", Direction: Credit, AmountMinor: 500},
		},
		MetadataJSON: []byte(`{"memo":"ok"}`),
	}
	vNoEff, _, err := ValidatePostCommand(basePost)
	if err != nil {
		t.Fatalf("ValidatePostCommand no eff: %v", err)
	}
	hNoEff := ComputeTransferRequestHash(vNoEff)

	eff := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	withEff := basePost
	withEff.EffectiveAt = &eff
	vWithEff, _, err := ValidatePostCommand(withEff)
	if err != nil {
		t.Fatalf("ValidatePostCommand with eff: %v", err)
	}
	hWithEff := ComputeTransferRequestHash(vWithEff)
	if hNoEff == hWithEff {
		t.Fatalf("expected ComputeTransferRequestHash to differ when EffectiveAt is set")
	}
}
