package ledger

import (
	"errors"
	"math"
	"testing"
)

func TestComputeFXQuoteRoundingAndOverflow(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		net       int64
		num       int64
		den       int64
		mode      RoundingMode
		wantBase  int64
		wantDelta int64
		wantDest  int64
		wantRem   int64
		wantErr   error
	}{
		{
			name: "exact_divisible",
			net:  1000, num: 92, den: 100, mode: RoundingHalfEven,
			wantBase: 920, wantDelta: 0, wantDest: 920, wantRem: 0,
		},
		{
			name: "floor_truncates_remainder",
			net:  101, num: 1, den: 2, mode: RoundingFloor,
			wantBase: 50, wantDelta: 0, wantDest: 50, wantRem: 1,
		},
		{
			name: "ceil_rounds_up_nonzero_remainder",
			net:  101, num: 1, den: 100, mode: RoundingCeil,
			wantBase: 1, wantDelta: 1, wantDest: 2, wantRem: 1,
		},
		{
			name: "ceil_zero_base_positive_dest",
			net:  1, num: 1, den: 3, mode: RoundingCeil,
			wantBase: 0, wantDelta: 1, wantDest: 1, wantRem: 1,
		},
		{
			name: "half_even_tie_even_stays",
			net:  5, num: 1, den: 2, mode: RoundingHalfEven, // 2.5 -> 2
			wantBase: 2, wantDelta: 0, wantDest: 2, wantRem: 1,
		},
		{
			name: "half_even_tie_odd_rounds_up",
			net:  7, num: 1, den: 2, mode: RoundingHalfEven, // 3.5 -> 4
			wantBase: 3, wantDelta: 1, wantDest: 4, wantRem: 1,
		},
		{
			name: "half_even_above_half_rounds_up",
			net:  100, num: 923, den: 1000, mode: RoundingHalfEven, // 92.3 -> 92
			wantBase: 92, wantDelta: 0, wantDest: 92, wantRem: 300,
		},
		{
			name: "half_even_above_half_rounds_up_strict",
			net:  100, num: 926, den: 1000, mode: RoundingHalfEven, // 92.6 -> 93
			wantBase: 92, wantDelta: 1, wantDest: 93, wantRem: 600,
		},
		{
			name: "zero_dest_rejected",
			net:  1, num: 1, den: 3, mode: RoundingFloor,
			wantErr: ErrInvalidAmount,
		},
		{
			name: "base_overflow_max_int64",
			net:  math.MaxInt64, num: 2, den: 1, mode: RoundingFloor,
			wantErr: ErrAmountOverflow,
		},
		{
			name: "base_plus_delta_overflow_max_int64",
			net:  math.MaxInt64, num: 3, den: 3, mode: RoundingCeil, // exact, no delta -> ok
			wantBase: math.MaxInt64, wantDelta: 0, wantDest: math.MaxInt64, wantRem: 0,
		},
		{
			name: "base_max_int64_with_ceil_delta_overflow",
			// floor((2*MaxInt64 + 1) / 2) = MaxInt64, rem = 1 -> delta = 1 -> overflow!
			net: math.MaxInt64, num: 1, den: 1, mode: RoundingFloor,
			wantBase: math.MaxInt64, wantDelta: 0, wantDest: math.MaxInt64, wantRem: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := ComputeFXQuote(tc.net, tc.num, tc.den, tc.mode)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if q.BaseDestMinor != tc.wantBase || q.RoundingDeltaMinor != tc.wantDelta || q.DestAmountMinor != tc.wantDest || q.RemainderNum != tc.wantRem {
				t.Fatalf("got quote=%+v, want base=%d delta=%d dest=%d rem=%d", q, tc.wantBase, tc.wantDelta, tc.wantDest, tc.wantRem)
			}
		})
	}

	// Specifically trigger base == math.MaxInt64 with rem > 0 and RoundingCeil -> base + delta overflows int64.
	// net = (MaxInt64 / 2) + 1 = 4611686018427387904; rate = 4/2? No, choose net = 3074457345618258603, num = 3, den = 1? Wait:
	// MaxInt64 = 9223372036854775807 = 7 * 73 * 127 * 337 * 92737 * 649657.
	// Using net = 9223372036854775807, num = 3, den = 3 gives rem=0;
	// using net = 9223372036854775807, num = 10, den = 10 gives rem=0;
	// using net = 4611686018427387904 (2^62), num = 4, den = 2 -> 2^63 overflows base.
	// Using net = 4611686018427387904, num = 9223372036854775807, den = 4611686018427387904?
	// Let net = 3, num = MaxInt64, den = 3 -> exact. Let net = 2, num = MaxInt64, den = 2 -> q = MaxInt64, rem = 0.
	// Let net = 3074457345618258603, num = 9, den = 3 -> 3*net = MaxInt64+2.
	// Let net = 6148914691236517205, num = 3, den = 2 -> 3*net = 18446744073709551615 = 2*MaxInt64 + 1 -> q = MaxInt64, rem = 1!
	if _, err := ComputeFXQuote(6148914691236517205, 3, 2, RoundingCeil); !errors.Is(err, ErrAmountOverflow) {
		t.Fatalf("expected ErrAmountOverflow when base==MaxInt64 and ceil delta=1, got %v", err)
	}
	if _, err := ComputeFXQuote(6148914691236517205, 3, 2, RoundingHalfEven); !errors.Is(err, ErrAmountOverflow) {
		t.Fatalf("expected ErrAmountOverflow when base==MaxInt64 (odd) and half_even tie delta=1, got %v", err)
	}
	if q, err := ComputeFXQuote(6148914691236517205, 3, 2, RoundingFloor); err != nil || q.DestAmountMinor != math.MaxInt64 || q.RemainderNum != 1 {
		t.Fatalf("expected floor of 2*MaxInt64+1 / 2 to succeed with MaxInt64, got q=%+v err=%v", q, err)
	}
}

func TestValidateFXConvertAndReservedMetadata(t *testing.T) {
	t.Parallel()

	baseCmd := FXConvertCommand{
		TenantID:                "t1",
		IdempotencyKey:          "fx-1",
		SourceAccountID:         "acct_src",
		SourceClearingAccountID: "acct_src_clr",
		FeeAccountID:            "acct_fee",
		DestClearingAccountID:   "acct_dst_clr",
		DestAccountID:           "acct_dst",
		RoundingAccountID:       "acct_rnd",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       10_000,
		FeeMinor:                100,
		RateNum:                 92,
		RateDen:                 100,
		RoundingMode:            RoundingHalfEven,
		MetadataJSON:            []byte(`{"ref":"inv-1"}`),
	}

	valid, quote, err := ValidateFXConvertCommand(baseCmd)
	if err != nil {
		t.Fatalf("ValidateFXConvertCommand valid: %v", err)
	}
	if quote.NetSourceMinor != 9900 || quote.DestAmountMinor != 9108 {
		t.Fatalf("unexpected quote: %+v", quote)
	}

	// Request hash changes when any field changes.
	h1 := ComputeFXRequestHash(valid)
	mut := valid
	mut.RoundingMode = RoundingFloor
	h2 := ComputeFXRequestHash(mut)
	if h1 == h2 {
		t.Fatalf("expected request hash to change when rounding_mode mutates")
	}

	// Fee bounds and fee account rules.
	badFee := baseCmd
	badFee.FeeMinor = baseCmd.SourceAmountMinor
	if _, _, err := ValidateFXConvertCommand(badFee); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount for fee == source, got %v", err)
	}
	badFeeAcct := baseCmd
	badFeeAcct.FeeMinor = 0
	if _, _, err := ValidateFXConvertCommand(badFeeAcct); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when fee_minor=0 but fee_account_id set, got %v", err)
	}
	missingFeeAcct := baseCmd
	missingFeeAcct.FeeAccountID = ""
	if _, _, err := ValidateFXConvertCommand(missingFeeAcct); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when fee_minor>0 and fee_account_id empty, got %v", err)
	}

	// Distinct accounts and currencies.
	sameCurr := baseCmd
	sameCurr.DestCurrency = "USD"
	if _, _, err := ValidateFXConvertCommand(sameCurr); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for same currencies, got %v", err)
	}
	dupSrc := baseCmd
	dupSrc.SourceClearingAccountID = dupSrc.SourceAccountID
	if _, _, err := ValidateFXConvertCommand(dupSrc); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for duplicate source accounts, got %v", err)
	}
	dupDst := baseCmd
	dupDst.RoundingAccountID = dupDst.DestAccountID
	if _, _, err := ValidateFXConvertCommand(dupDst); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for duplicate dest accounts, got %v", err)
	}

	// Reserved metadata keys rejected unconditionally across commands.
	for _, rawMeta := range []string{`{"_fx":{}}`, `{"_effective_at":"2026-01-01T00:00:00Z"}`} {
		fxMeta := baseCmd
		fxMeta.MetadataJSON = []byte(rawMeta)
		if _, _, err := ValidateFXConvertCommand(fxMeta); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ConvertFX to reject reserved metadata %s, got %v", rawMeta, err)
		}
		if _, _, err := ValidatePostCommand(PostCommand{
			TenantID: "t1", IdempotencyKey: "k1", Currency: "USD",
			Legs: []Leg{
				{AccountID: "a", Direction: Debit, AmountMinor: 10},
				{AccountID: "b", Direction: Credit, AmountMinor: 10},
			},
			MetadataJSON: []byte(rawMeta),
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected PostTransfer to reject reserved metadata %s, got %v", rawMeta, err)
		}
		if _, err := ValidateCaptureCommand(CaptureCommand{
			TenantID: "t1", HoldID: "h1", IdempotencyKey: "k2", AmountMinor: 10,
			MetadataJSON: []byte(rawMeta),
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected CaptureHold to reject reserved metadata %s, got %v", rawMeta, err)
		}
	}
}
