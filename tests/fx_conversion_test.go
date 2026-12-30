package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

type fxEngineWithBase interface {
	ledger.Engine
	ledger.FXEngine
}

func setupFXAccounts(t *testing.T, eng ledger.Engine, tenant string, guardRounding bool) {
	t.Helper()
	ctx := context.Background()
	accts := []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_treasury_usd", Name: "USD Treasury", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_treasury_eur", Name: "EUR Treasury", Currency: "EUR", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice_usd", Name: "Alice USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_alice_eur", Name: "Alice EUR", Currency: "EUR", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_fx_clearing_usd", Name: "FX Clearing USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_fx_clearing_eur", Name: "FX Clearing EUR", Currency: "EUR", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_fx_fee_usd", Name: "FX Fee USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_fx_fee_eur", Name: "FX Fee EUR", Currency: "EUR", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_fx_rounding_usd", Name: "FX Rounding USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: guardRounding},
		{TenantID: tenant, AccountID: "acct_fx_rounding_eur", Name: "FX Rounding EUR", Currency: "EUR", NormalSide: ledger.CreditNormal, EnforceNonNegative: guardRounding},
	}
	for _, a := range accts {
		if _, err := eng.CreateAccount(ctx, a); err != nil {
			t.Fatalf("CreateAccount(%s): %v", a.AccountID, err)
		}
	}
	// Fund Alice USD and FX clearing/rounding pools.
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "seed-usd", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury_usd", Direction: ledger.Debit, AmountMinor: 2_000_000},
			{AccountID: "acct_alice_usd", Direction: ledger.Credit, AmountMinor: 1_000_000},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 900_000},
			{AccountID: "acct_fx_rounding_usd", Direction: ledger.Credit, AmountMinor: 100_000},
		},
	}); err != nil {
		t.Fatalf("seed USD: %v", err)
	}
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "seed-eur", Currency: "EUR",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury_eur", Direction: ledger.Debit, AmountMinor: 2_000_000},
			{AccountID: "acct_alice_eur", Direction: ledger.Credit, AmountMinor: 1_000_000},
			{AccountID: "acct_fx_clearing_eur", Direction: ledger.Credit, AmountMinor: 999_999},
			{AccountID: "acct_fx_rounding_eur", Direction: ledger.Credit, AmountMinor: 1},
		},
	}); err != nil {
		t.Fatalf("seed EUR: %v", err)
	}
}

func runFXSuiteOnEngine(t *testing.T, name string, eng fxEngineWithBase, tenant string) {
	t.Helper()
	ctx := context.Background()
	setupFXAccounts(t, eng, tenant, true)

	// 1. Dual-currency conversion with fee + half_even rounding (+1 from guarded rounding pool of 1).
	// Net = 101 - 0? Let's use source=117, fee=10 -> net=107; rate=1/2 -> 53.5 -> half_even rounds odd 53 to 54 (delta=+1)!
	conv, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID:                tenant,
		IdempotencyKey:          "fx-round-1",
		SourceAccountID:         "acct_alice_usd",
		SourceClearingAccountID: "acct_fx_clearing_usd",
		FeeAccountID:            "acct_fx_fee_usd",
		DestClearingAccountID:   "acct_fx_clearing_eur",
		DestAccountID:           "acct_alice_eur",
		RoundingAccountID:       "acct_fx_rounding_eur",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       117,
		FeeMinor:                10,
		RateNum:                 1,
		RateDen:                 2,
		RoundingMode:            ledger.RoundingHalfEven,
		MetadataJSON:            []byte(`{"quote_id":"q-001"}`),
	})
	if err != nil {
		t.Fatalf("[%s] ConvertFX: %v", name, err)
	}
	if conv.Replayed || conv.NetSourceMinor != 107 || conv.BaseDestMinor != 53 || conv.RoundingDeltaMinor != 1 || conv.DestAmountMinor != 54 || conv.RemainderNum != 1 {
		t.Fatalf("[%s] unexpected conversion: %+v", name, conv)
	}
	if conv.DestEntry.Seq != conv.SourceEntry.Seq+1 {
		t.Fatalf("[%s] expected consecutive seqs, got src=%d dst=%d", name, conv.SourceEntry.Seq, conv.DestEntry.Seq)
	}

	// Exact replay returns identical conversion with Replayed=true.
	replay, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID:                tenant,
		IdempotencyKey:          "fx-round-1",
		SourceAccountID:         "acct_alice_usd",
		SourceClearingAccountID: "acct_fx_clearing_usd",
		FeeAccountID:            "acct_fx_fee_usd",
		DestClearingAccountID:   "acct_fx_clearing_eur",
		DestAccountID:           "acct_alice_eur",
		RoundingAccountID:       "acct_fx_rounding_eur",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       117,
		FeeMinor:                10,
		RateNum:                 1,
		RateDen:                 2,
		RoundingMode:            ledger.RoundingHalfEven,
		MetadataJSON:            []byte(`{"quote_id":"q-001"}`),
	})
	if err != nil || !replay.Replayed || replay.ConversionID != conv.ConversionID || replay.DestEntry.Seq != conv.DestEntry.Seq {
		t.Fatalf("[%s] replay mismatch: replay=%+v err=%v", name, replay, err)
	}

	// Mutated rounding_mode with same Idempotency-Key -> ErrIdempotencyConflict.
	if _, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID:                tenant,
		IdempotencyKey:          "fx-round-1",
		SourceAccountID:         "acct_alice_usd",
		SourceClearingAccountID: "acct_fx_clearing_usd",
		FeeAccountID:            "acct_fx_fee_usd",
		DestClearingAccountID:   "acct_fx_clearing_eur",
		DestAccountID:           "acct_alice_eur",
		RoundingAccountID:       "acct_fx_rounding_eur",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       117,
		FeeMinor:                10,
		RateNum:                 1,
		RateDen:                 2,
		RoundingMode:            ledger.RoundingFloor,
		MetadataJSON:            []byte(`{"quote_id":"q-001"}`),
	}); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("[%s] expected ErrIdempotencyConflict, got %v", name, err)
	}

	// 2. Guarded rounding account now has 0 balance; another +1 rounding conversion MUST roll back BOTH currencies!
	beforeAliceUSD, _ := eng.GetBalance(ctx, tenant, "acct_alice_usd")
	beforeAliceEUR, _ := eng.GetBalance(ctx, tenant, "acct_alice_eur")
	recBefore, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !recBefore.Verified {
		t.Fatalf("[%s] VerifyIntegrity before overdraft: rec=%+v err=%v", name, recBefore, err)
	}
	if _, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID:                tenant,
		IdempotencyKey:          "fx-round-overdraft",
		SourceAccountID:         "acct_alice_usd",
		SourceClearingAccountID: "acct_fx_clearing_usd",
		DestClearingAccountID:   "acct_fx_clearing_eur",
		DestAccountID:           "acct_alice_eur",
		RoundingAccountID:       "acct_fx_rounding_eur",
		SourceCurrency:          "USD",
		DestCurrency:            "EUR",
		SourceAmountMinor:       7,
		RateNum:                 1,
		RateDen:                 2,
		RoundingMode:            ledger.RoundingCeil, // requires delta=1 from empty acct_fx_rounding_eur
	}); !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("[%s] expected ErrInsufficientFunds on guarded rounding pool, got %v", name, err)
	}
	afterAliceUSD, _ := eng.GetBalance(ctx, tenant, "acct_alice_usd")
	afterAliceEUR, _ := eng.GetBalance(ctx, tenant, "acct_alice_eur")
	recAfter, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !recAfter.Verified || recAfter.HeadSeq != recBefore.HeadSeq {
		t.Fatalf("[%s] failed FX mutated head_seq: before=%d after=%d err=%v", name, recBefore.HeadSeq, recAfter.HeadSeq, err)
	}
	if afterAliceUSD.Available != beforeAliceUSD.Available || afterAliceEUR.Available != beforeAliceEUR.Available {
		t.Fatalf("[%s] failed FX mutated balances", name)
	}

	// 3. 32-goroutine symmetric USD->EUR and EUR->USD conversions (deadlock-free, 0 drift).
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var c ledger.FXConvertCommand
			if id%2 == 0 {
				c = ledger.FXConvertCommand{
					TenantID:                tenant,
					IdempotencyKey:          fmt.Sprintf("fx-sym-u2e-%d", id),
					SourceAccountID:         "acct_alice_usd",
					SourceClearingAccountID: "acct_fx_clearing_usd",
					FeeAccountID:            "acct_fx_fee_usd",
					DestClearingAccountID:   "acct_fx_clearing_eur",
					DestAccountID:           "acct_alice_eur",
					RoundingAccountID:       "acct_fx_rounding_eur",
					SourceCurrency:          "USD",
					DestCurrency:            "EUR",
					SourceAmountMinor:       110,
					FeeMinor:                10,
					RateNum:                 90,
					RateDen:                 100,
					RoundingMode:            ledger.RoundingFloor,
				}
			} else {
				c = ledger.FXConvertCommand{
					TenantID:                tenant,
					IdempotencyKey:          fmt.Sprintf("fx-sym-e2u-%d", id),
					SourceAccountID:         "acct_alice_eur",
					SourceClearingAccountID: "acct_fx_clearing_eur",
					FeeAccountID:            "acct_fx_fee_eur",
					DestClearingAccountID:   "acct_fx_clearing_usd",
					DestAccountID:           "acct_alice_usd",
					RoundingAccountID:       "acct_fx_rounding_usd",
					SourceCurrency:          "EUR",
					DestCurrency:            "USD",
					SourceAmountMinor:       110,
					FeeMinor:                10,
					RateNum:                 110,
					RateDen:                 100,
					RoundingMode:            ledger.RoundingFloor,
				}
			}
			res, err := eng.ConvertFX(ctx, c)
			if err != nil {
				errCh <- fmt.Errorf("worker %d: %w", id, err)
				return
			}
			if res.DestEntry.Seq != res.SourceEntry.Seq+1 {
				errCh <- fmt.Errorf("worker %d non-consecutive seqs: %d, %d", id, res.SourceEntry.Seq, res.DestEntry.Seq)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("[%s] concurrent FX error: %v", name, err)
	}

	finalRec, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !finalRec.Verified || len(finalRec.TrialBalances) != 2 {
		t.Fatalf("[%s] final VerifyIntegrity failed: rec=%+v err=%v", name, finalRec, err)
	}
	for _, tb := range finalRec.TrialBalances {
		if tb.PostedDebits != tb.PostedCredits {
			t.Fatalf("[%s] currency %s unbalanced: %+v", name, tb.Currency, tb)
		}
	}
}

func TestFXConversionsSQLitePostgresAndHTTP(t *testing.T) {
	ctx := context.Background()

	// 1. SQLite WAL
	sqPath := filepath.Join(t.TempDir(), "fx.db")
	sq, err := sqlite.Open(ctx, sqPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer sq.Close()
	runFXSuiteOnEngine(t, "sqlite", sq, "t_fx_sq")

	// 2. testpgsim with strict lock order + 40001 retry injection
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true, Inject40001EveryN: 3})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate: %v", err)
	}
	runFXSuiteOnEngine(t, "testpgsim", pgSim, "t_fx_sim")
	if sim.RetriesObserved() == 0 {
		t.Fatalf("expected 40001 retries to be exercised on testpgsim")
	}

	// 3. HTTP POST /v1/fx/convert contract & concurrent same-key replay
	ts := httptest.NewServer(httpapi.NewHandler(sq))
	defer ts.Close()

	// Float rate_num -> 400
	resp, err := http.Post(ts.URL+"/v1/fx/convert", "application/json", bytes.NewBufferString(`{
		"tenant_id":"t_fx_sq","source_account_id":"acct_alice_usd","source_clearing_account_id":"acct_fx_clearing_usd",
		"dest_clearing_account_id":"acct_fx_clearing_eur","dest_account_id":"acct_alice_eur","rounding_account_id":"acct_fx_rounding_eur",
		"source_currency":"USD","dest_currency":"EUR","source_amount_minor":100,"rate_num":1.08,"rate_den":100,"rounding_mode":"floor"
	}`))
	if err != nil {
		t.Fatalf("http float post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for float rate_num, got %d", resp.StatusCode)
	}

	// Missing Idempotency-Key -> 400
	validBody := `{
		"tenant_id":"t_fx_sq","source_account_id":"acct_alice_usd","source_clearing_account_id":"acct_fx_clearing_usd",
		"fee_account_id":"acct_fx_fee_usd","dest_clearing_account_id":"acct_fx_clearing_eur","dest_account_id":"acct_alice_eur",
		"rounding_account_id":"acct_fx_rounding_eur","source_currency":"USD","dest_currency":"EUR",
		"source_amount_minor":110,"fee_minor":10,"rate_num":108,"rate_den":100,"rounding_mode":"half_even"
	}`
	resp, err = http.Post(ts.URL+"/v1/fx/convert", "application/json", bytes.NewBufferString(validBody))
	if err != nil {
		t.Fatalf("http missing idem post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing Idempotency-Key, got %d", resp.StatusCode)
	}

	// User-spoofed {"_fx":{}} metadata -> 400
	spoofBody := `{
		"tenant_id":"t_fx_sq","source_account_id":"acct_alice_usd","source_clearing_account_id":"acct_fx_clearing_usd",
		"dest_clearing_account_id":"acct_fx_clearing_eur","dest_account_id":"acct_alice_eur",
		"rounding_account_id":"acct_fx_rounding_eur","source_currency":"USD","dest_currency":"EUR",
		"source_amount_minor":100,"rate_num":108,"rate_den":100,"rounding_mode":"floor","metadata":{"_fx":{}}
	}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fx/convert", bytes.NewBufferString(spoofBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "http-fx-spoof")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http spoof post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for spoofed _fx metadata, got %d", resp.StatusCode)
	}

	// Concurrent same-key HTTP replay -> 1x 201 + 15x 200 with X-Idempotent-Replay: true
	var wg sync.WaitGroup
	var mu sync.Mutex
	created, replayed := 0, 0
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/fx/convert", bytes.NewBufferString(validBody))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Idempotency-Key", "http-fx-race-1")
			res, err := http.DefaultClient.Do(r)
			if err != nil {
				t.Errorf("http race post: %v", err)
				return
			}
			defer res.Body.Close()
			var out ledger.FXConversion
			if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
				t.Errorf("decode fx resp: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			switch res.StatusCode {
			case http.StatusCreated:
				created++
			case http.StatusOK:
				if res.Header.Get("X-Idempotent-Replay") != "true" || !out.Replayed {
					t.Errorf("expected X-Idempotent-Replay=true on 200")
				}
				replayed++
			default:
				t.Errorf("unexpected status %d", res.StatusCode)
			}
		}()
	}
	wg.Wait()
	if created != 1 || replayed != 15 {
		t.Fatalf("expected 1 created and 15 replayed, got created=%d replayed=%d", created, replayed)
	}

	// 4. Live PostgreSQL when DATABASE_URL is configured
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_fx_live_%d", time.Now().UnixNano())
		runFXSuiteOnEngine(t, "live-postgres", live, tenant)
	}
}

func TestFXTamperProofsSQLiteAndPostgres(t *testing.T) {
	ctx := context.Background()

	// Helper to commit the exact conversion for paired-field forgery & deletion tests:
	// source=110, fee=10, net=100, rate=108/100, base=108, rem=0, delta=0, dest=108.
	commitTargetFX := func(t *testing.T, eng fxEngineWithBase, tenant string) ledger.FXConversion {
		t.Helper()
		setupFXAccounts(t, eng, tenant, false)
		conv, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
			TenantID:                tenant,
			IdempotencyKey:          "fx-tamper-target",
			SourceAccountID:         "acct_alice_usd",
			SourceClearingAccountID: "acct_fx_clearing_usd",
			FeeAccountID:            "acct_fx_fee_usd",
			DestClearingAccountID:   "acct_fx_clearing_eur",
			DestAccountID:           "acct_alice_eur",
			RoundingAccountID:       "acct_fx_rounding_eur",
			SourceCurrency:          "USD",
			DestCurrency:            "EUR",
			SourceAmountMinor:       110,
			FeeMinor:                10,
			RateNum:                 108,
			RateDen:                 100,
			RoundingMode:            ledger.RoundingFloor,
		})
		if err != nil {
			t.Fatalf("commitTargetFX: %v", err)
		}
		return conv
	}

	// 1. SQLite tamper proofs: trigger block, paired-field forgery, deleted row bijection.
	dir := t.TempDir()
	origPath := filepath.Join(dir, "fx_orig.db")
	orig, err := sqlite.Open(ctx, origPath)
	if err != nil {
		t.Fatalf("sqlite.Open orig: %v", err)
	}
	conv := commitTargetFX(t, orig, "t_fx_tamp")
	// Trigger blocks UPDATE and DELETE on fx_conversions.
	if _, err := orig.DB().ExecContext(ctx, `UPDATE fx_conversions SET fee_minor = 0 WHERE tenant_id = 't_fx_tamp'`); err == nil {
		t.Fatalf("expected SQLite trigger to block UPDATE on fx_conversions")
	}
	if _, err := orig.DB().ExecContext(ctx, `DELETE FROM fx_conversions WHERE tenant_id = 't_fx_tamp'`); err == nil {
		t.Fatalf("expected SQLite trigger to block DELETE on fx_conversions")
	}
	if _, err := orig.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	_ = orig.Close()

	// Case A: Paired-field forgery (fee_minor=0, net_source_minor=110, rate_den=110 -> still passes algebraic net*108 == 108*110!).
	forgedPath := filepath.Join(dir, "fx_forged.db")
	copyFile(t, origPath, forgedPath)
	rawDB, err := sql.Open("sqlite", forgedPath)
	if err != nil {
		t.Fatalf("open forged: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
		DROP TRIGGER trg_fx_conversions_no_update;
		UPDATE fx_conversions
		SET fee_minor = 0, net_source_minor = 110, rate_den = 110
		WHERE tenant_id = 't_fx_tamp' AND conversion_id = ?;
	`, conv.ConversionID); err != nil {
		t.Fatalf("forge fx_conversions: %v", err)
	}
	_ = rawDB.Close()
	forgedStore, err := sqlite.Open(ctx, forgedPath)
	if err != nil {
		t.Fatalf("reopen forged: %v", err)
	}
	rec, err := forgedStore.VerifyIntegrity(ctx, "t_fx_tamp")
	_ = forgedStore.Close()
	if !errors.Is(err, ledger.ErrIntegrityViolation) || rec.Verified || rec.CorruptedSeq != conv.SourceEntry.Seq {
		t.Fatalf("SQLite paired-field forgery: want ErrIntegrityViolation CorruptedSeq=%d, got rec=%+v err=%v", conv.SourceEntry.Seq, rec, err)
	}

	// Case B: Deleted fx_conversions row bijection check.
	delPath := filepath.Join(dir, "fx_deleted.db")
	copyFile(t, origPath, delPath)
	rawDel, err := sql.Open("sqlite", delPath)
	if err != nil {
		t.Fatalf("open del: %v", err)
	}
	if _, err := rawDel.ExecContext(ctx, `
		DROP TRIGGER trg_fx_conversions_no_delete;
		DELETE FROM fx_conversions WHERE tenant_id = 't_fx_tamp' AND conversion_id = ?;
	`, conv.ConversionID); err != nil {
		t.Fatalf("delete fx_conversions: %v", err)
	}
	_ = rawDel.Close()
	delStore, err := sqlite.Open(ctx, delPath)
	if err != nil {
		t.Fatalf("reopen del: %v", err)
	}
	rec, err = delStore.VerifyIntegrity(ctx, "t_fx_tamp")
	_ = delStore.Close()
	if !errors.Is(err, ledger.ErrIntegrityViolation) || rec.Verified || rec.CorruptedSeq != conv.SourceEntry.Seq {
		t.Fatalf("SQLite deleted row: want ErrIntegrityViolation CorruptedSeq=%d, got rec=%+v err=%v", conv.SourceEntry.Seq, rec, err)
	}

	// 2. testpgsim tamper proofs (trigger block, paired-field forgery, deleted row).
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate: %v", err)
	}
	simConv := commitTargetFX(t, pgSim, "t_fx_sim_tamp")
	if _, err := sim.Exec(ctx, `UPDATE fx_conversions SET fee_minor = $1, net_source_minor = $2, rate_den = $3 WHERE tenant_id = $4 AND conversion_id = $5`, int64(0), int64(110), int64(110), "t_fx_sim_tamp", simConv.ConversionID); err == nil {
		t.Fatalf("expected testpgsim trigger to block UPDATE on fx_conversions")
	}
	sim.SetTriggersEnabled(false)
	if _, err := sim.Exec(ctx, `UPDATE fx_conversions SET fee_minor = $1, net_source_minor = $2, rate_den = $3 WHERE tenant_id = $4 AND conversion_id = $5`, int64(0), int64(110), int64(110), "t_fx_sim_tamp", simConv.ConversionID); err != nil {
		t.Fatalf("sim forge fx_conversions: %v", err)
	}
	sim.SetTriggersEnabled(true)
	if rec, err := pgSim.VerifyIntegrity(ctx, "t_fx_sim_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != simConv.SourceEntry.Seq {
		t.Fatalf("testpgsim paired-field forgery: want CorruptedSeq=%d, got rec=%+v err=%v", simConv.SourceEntry.Seq, rec, err)
	}

	sim.SetTriggersEnabled(false)
	if _, err := sim.Exec(ctx, `DELETE FROM fx_conversions WHERE tenant_id = $1 AND conversion_id = $2`, "t_fx_sim_tamp", simConv.ConversionID); err != nil {
		t.Fatalf("sim delete fx_conversions: %v", err)
	}
	sim.SetTriggersEnabled(true)
	if rec, err := pgSim.VerifyIntegrity(ctx, "t_fx_sim_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != simConv.SourceEntry.Seq {
		t.Fatalf("testpgsim deleted row: want CorruptedSeq=%d, got rec=%+v err=%v", simConv.SourceEntry.Seq, rec, err)
	}

	// 3. Live PostgreSQL tamper & TRUNCATE proofs when DATABASE_URL is set.
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_fx_live_tamp_%d", time.Now().UnixNano())
		liveConv := commitTargetFX(t, live, tenant)

		if _, err := live.Pool().Exec(ctx, `UPDATE fx_conversions SET fee_minor = 0 WHERE tenant_id = $1`, tenant); err == nil {
			t.Fatalf("expected PG trigger to block UPDATE on fx_conversions")
		}
		if _, err := live.Pool().Exec(ctx, `DELETE FROM fx_conversions WHERE tenant_id = $1`, tenant); err == nil {
			t.Fatalf("expected PG trigger to block DELETE on fx_conversions")
		}
		if _, err := live.Pool().Exec(ctx, `TRUNCATE fx_conversions`); err == nil {
			t.Fatalf("expected PG trigger to block TRUNCATE on fx_conversions")
		}

		// Paired-field forgery inside a rolled-back transaction would not persist; temporarily disable trigger
		// strictly for this isolated tenant test and restore immediately via defer.
		_, err = live.Pool().Exec(ctx, `ALTER TABLE fx_conversions DISABLE TRIGGER trg_fx_conversions_immutable`)
		if err != nil {
			t.Fatalf("disable trigger: %v", err)
		}
		defer func() {
			_, _ = live.Pool().Exec(ctx, `ALTER TABLE fx_conversions ENABLE TRIGGER trg_fx_conversions_immutable`)
		}()
		if _, err := live.Pool().Exec(ctx, `UPDATE fx_conversions SET fee_minor = 0, net_source_minor = 110, rate_den = 110 WHERE tenant_id = $1 AND conversion_id = $2`, tenant, liveConv.ConversionID); err != nil {
			t.Fatalf("live forge: %v", err)
		}
		if rec, err := live.VerifyIntegrity(ctx, tenant); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != liveConv.SourceEntry.Seq {
			t.Fatalf("live PG paired-field forgery: want CorruptedSeq=%d, got rec=%+v err=%v", liveConv.SourceEntry.Seq, rec, err)
		}
		if _, err := live.Pool().Exec(ctx, `DELETE FROM fx_conversions WHERE tenant_id = $1 AND conversion_id = $2`, tenant, liveConv.ConversionID); err != nil {
			t.Fatalf("live delete: %v", err)
		}
		if rec, err := live.VerifyIntegrity(ctx, tenant); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != liveConv.SourceEntry.Seq {
			t.Fatalf("live PG deleted row: want CorruptedSeq=%d, got rec=%+v err=%v", liveConv.SourceEntry.Seq, rec, err)
		}
	}
}
