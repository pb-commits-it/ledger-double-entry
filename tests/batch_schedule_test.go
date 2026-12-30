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

type batchScheduleEngine interface {
	ledger.Engine
	ledger.BatchEngine
	ledger.ScheduleEngine
}

func setupBatchScheduleAccounts(t *testing.T, eng ledger.Engine, tenant string) {
	t.Helper()
	ctx := context.Background()
	for _, a := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_treasury", Name: "Treasury", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice", Name: "Alice", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_bob", Name: "Bob", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_carol", Name: "Carol", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := eng.CreateAccount(ctx, a); err != nil {
			t.Fatalf("CreateAccount(%s): %v", a.AccountID, err)
		}
	}
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "seed-bs", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: 100_000},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 100_000},
		},
	}); err != nil {
		t.Fatalf("seed-bs: %v", err)
	}
}

func runBatchScheduleSuite(t *testing.T, name string, eng batchScheduleEngine, tenant string) {
	t.Helper()
	ctx := context.Background()
	setupBatchScheduleAccounts(t, eng, tenant)

	// 1. Multi-entry batch where entry 3 overdrafts MUST roll back entries 1 & 2 completely.
	rec0, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec0.Verified {
		t.Fatalf("[%s] initial verify: %+v err=%v", name, rec0, err)
	}
	if _, err := eng.PostBatch(ctx, ledger.BatchCommand{
		TenantID: tenant, IdempotencyKey: "batch-overdraft",
		Entries: []ledger.BatchEntrySpec{
			{Currency: "USD", Legs: []ledger.Leg{
				{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 1_000},
				{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 1_000},
			}},
			{Currency: "USD", Legs: []ledger.Leg{
				{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 500},
				{AccountID: "acct_carol", Direction: ledger.Credit, AmountMinor: 500},
			}},
			{Currency: "USD", Legs: []ledger.Leg{
				{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 600}, // Alice only has 500 -> overdraft!
				{AccountID: "acct_carol", Direction: ledger.Credit, AmountMinor: 600},
			}},
		},
	}); !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("[%s] expected ErrInsufficientFunds on entry 3, got %v", name, err)
	}
	recAfterFail, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || recAfterFail.HeadSeq != rec0.HeadSeq {
		t.Fatalf("[%s] overdraft batch mutated head_seq: before=%d after=%d err=%v", name, rec0.HeadSeq, recAfterFail.HeadSeq, err)
	}
	aliceBal, _ := eng.GetBalance(ctx, tenant, "acct_alice")
	if aliceBal.Available != 0 {
		t.Fatalf("[%s] overdraft batch leaked Alice balance: %d", name, aliceBal.Available)
	}

	// 2. Intra-batch funding: entry 1 funds Alice (1,000), entry 2 spends from Alice (700) with effective_at.
	eff1 := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	batchCmd := ledger.BatchCommand{
		TenantID: tenant, IdempotencyKey: "batch-ok-1",
		Entries: []ledger.BatchEntrySpec{
			{Currency: "USD", Legs: []ledger.Leg{
				{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 1_000},
				{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 1_000},
			}},
			{Currency: "USD", EffectiveAt: &eff1, MetadataJSON: []byte(`{"note":"second"}`), Legs: []ledger.Leg{
				{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 700},
				{AccountID: "acct_carol", Direction: ledger.Credit, AmountMinor: 700},
			}},
		},
	}
	res, err := eng.PostBatch(ctx, batchCmd)
	if err != nil {
		t.Fatalf("[%s] PostBatch valid: %v", name, err)
	}
	if res.Replayed || len(res.Entries) != 2 || res.Entries[1].Seq != res.Entries[0].Seq+1 {
		t.Fatalf("[%s] unexpected batch result: %+v", name, res)
	}
	replay, err := eng.PostBatch(ctx, batchCmd)
	if err != nil || !replay.Replayed || replay.BatchID != res.BatchID || len(replay.Entries) != 2 {
		t.Fatalf("[%s] batch replay mismatch: replay=%+v err=%v", name, replay, err)
	}

	// Concurrent opposing batches deadlock-free.
	var bwg sync.WaitGroup
	bErrs := make(chan error, 32)
	for g := 0; g < 16; g++ {
		bwg.Add(1)
		go func(id int) {
			defer bwg.Done()
			from, to := "acct_bob", "acct_carol"
			if id%2 == 1 {
				from, to = "acct_carol", "acct_bob"
			}
			// Give Carol enough funds first via treasury -> Carol or use Bob/Alice? Wait: Carol has 700, 8*10 = 80 <= 700!
			r, err := eng.PostBatch(ctx, ledger.BatchCommand{
				TenantID: tenant, IdempotencyKey: fmt.Sprintf("batch-conc-%d", id),
				Entries: []ledger.BatchEntrySpec{
					{Currency: "USD", Legs: []ledger.Leg{
						{AccountID: from, Direction: ledger.Debit, AmountMinor: 10},
						{AccountID: to, Direction: ledger.Credit, AmountMinor: 10},
					}},
					{Currency: "USD", Legs: []ledger.Leg{
						{AccountID: to, Direction: ledger.Debit, AmountMinor: 10},
						{AccountID: from, Direction: ledger.Credit, AmountMinor: 10},
					}},
				},
			})
			if err != nil {
				bErrs <- err
				return
			}
			if len(r.Entries) != 2 {
				bErrs <- fmt.Errorf("expected exact 2 entries in retry-safe batch, got %d", len(r.Entries))
			}
		}(g)
	}
	bwg.Wait()
	close(bErrs)
	for err := range bErrs {
		t.Fatalf("[%s] concurrent batch error: %v", name, err)
	}

	// 3. Scheduled entries: wall-clock clamp, due materialization, underfunded failure isolation, duplicate schedule_id.
	futureTime := time.Now().UTC().Add(2 * time.Hour)
	dueTime := time.Now().UTC().Add(-2 * time.Minute)

	schedFuture, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "sch_future", IdempotencyKey: "idem-sch-future",
		Currency: "USD", EffectiveAt: futureTime,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil || schedFuture.Status != ledger.ScheduleStatusPending {
		t.Fatalf("[%s] schedule future: %+v err=%v", name, schedFuture, err)
	}
	// Duplicate schedule_id under different idempotency key -> ErrScheduleExists.
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "sch_future", IdempotencyKey: "idem-sch-future-dup",
		Currency: "USD", EffectiveAt: futureTime,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	}); !errors.Is(err, ledger.ErrScheduleExists) {
		t.Fatalf("[%s] expected ErrScheduleExists, got %v", name, err)
	}

	// Passing future asOf MUST clamp to wall-clock now and NOT materialize sch_future.
	mFuture, err := eng.MaterializeScheduledEntries(ctx, tenant, futureTime.Add(time.Hour), 100)
	if err != nil || mFuture.Posted != 0 || mFuture.Failed != 0 {
		t.Fatalf("[%s] wall-clock clamp failed: %+v err=%v", name, mFuture, err)
	}

	// Schedule one underfunded due entry (Alice only has 300, trying to spend 50,000) and one funded due entry.
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "sch_underfunded", IdempotencyKey: "idem-sch-fail",
		Currency: "USD", EffectiveAt: dueTime.Add(-time.Second),
		Legs: []ledger.Leg{
			{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 50_000},
			{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: 50_000},
		},
	}); err != nil {
		t.Fatalf("[%s] schedule underfunded: %v", name, err)
	}
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "sch_funded", IdempotencyKey: "idem-sch-ok",
		Currency: "USD", EffectiveAt: dueTime,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 250},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 250},
		},
	}); err != nil {
		t.Fatalf("[%s] schedule funded: %v", name, err)
	}

	mDue, err := eng.MaterializeScheduledEntries(ctx, tenant, time.Now().UTC(), 100)
	if err != nil || mDue.Posted != 1 || mDue.Failed != 1 {
		t.Fatalf("[%s] expected 1 posted and 1 failed, got %+v err=%v", name, mDue, err)
	}

	// 4. Concurrency races:
	// 4a. 8 concurrent MaterializeScheduledEntries workers racing on 12 due entries -> each posted exactly once.
	for i := 0; i < 12; i++ {
		if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
			TenantID: tenant, ScheduleID: fmt.Sprintf("sch_race_%02d", i),
			IdempotencyKey: fmt.Sprintf("idem-sch-race-%02d", i),
			Currency:       "USD", EffectiveAt: dueTime.Add(time.Duration(i) * time.Millisecond),
			Legs: []ledger.Leg{
				{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 25},
				{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 25},
			},
		}); err != nil {
			t.Fatalf("[%s] seed race schedule %d: %v", name, i, err)
		}
	}
	var mwg sync.WaitGroup
	var mMu sync.Mutex
	totalPosted, totalFailed := 0, 0
	mErrCh := make(chan error, 8)
	for w := 0; w < 8; w++ {
		mwg.Add(1)
		go func() {
			defer mwg.Done()
			mr, err := eng.MaterializeScheduledEntries(ctx, tenant, time.Now().UTC(), 50)
			if err != nil {
				mErrCh <- err
				return
			}
			mMu.Lock()
			totalPosted += mr.Posted
			totalFailed += mr.Failed
			mMu.Unlock()
		}()
	}
	mwg.Wait()
	close(mErrCh)
	for err := range mErrCh {
		t.Fatalf("[%s] concurrent materialize error: %v", name, err)
	}
	if totalPosted != 12 || totalFailed != 0 {
		t.Fatalf("[%s] expected exactly 12 posted across 8 racing workers, got posted=%d failed=%d", name, totalPosted, totalFailed)
	}

	// 4b. Concurrent MaterializeScheduledEntries vs CancelScheduledEntry on 6 due entries -> cleanly posted or canceled, 0 internal errors.
	for i := 0; i < 6; i++ {
		if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
			TenantID: tenant, ScheduleID: fmt.Sprintf("sch_mvc_%02d", i),
			IdempotencyKey: fmt.Sprintf("idem-sch-mvc-%02d", i),
			Currency:       "USD", EffectiveAt: dueTime,
			Legs: []ledger.Leg{
				{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 15},
				{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 15},
			},
		}); err != nil {
			t.Fatalf("[%s] seed mvc schedule %d: %v", name, i, err)
		}
	}
	var rwg sync.WaitGroup
	rErrCh := make(chan error, 16)
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		if _, err := eng.MaterializeScheduledEntries(ctx, tenant, time.Now().UTC(), 50); err != nil {
			rErrCh <- fmt.Errorf("materialize vs cancel: %w", err)
		}
	}()
	for i := 0; i < 6; i++ {
		rwg.Add(1)
		go func(idx int) {
			defer rwg.Done()
			_, err := eng.CancelScheduledEntry(ctx, tenant, fmt.Sprintf("sch_mvc_%02d", idx), fmt.Sprintf("cancel-mvc-%02d", idx))
			if err != nil && !errors.Is(err, ledger.ErrScheduleNotPending) {
				rErrCh <- fmt.Errorf("cancel mvc %d unexpected err: %w", idx, err)
			}
		}(i)
	}
	rwg.Wait()
	close(rErrCh)
	for err := range rErrCh {
		t.Fatalf("[%s] materialize vs cancel race error: %v", name, err)
	}

	// 4c. 16 concurrent CancelScheduledEntry calls with the SAME Idempotency-Key -> 1 fresh + 15 Replayed=true, 0 errors.
	var cwg sync.WaitGroup
	var cMu sync.Mutex
	freshCancels, replayCancels := 0, 0
	cErrCh := make(chan error, 16)
	for g := 0; g < 16; g++ {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			ce, err := eng.CancelScheduledEntry(ctx, tenant, "sch_future", "idem-cancel-future-race")
			if err != nil {
				cErrCh <- err
				return
			}
			if ce.Status != ledger.ScheduleStatusCanceled {
				cErrCh <- fmt.Errorf("expected canceled status, got %q", ce.Status)
				return
			}
			cMu.Lock()
			if ce.Replayed {
				replayCancels++
			} else {
				freshCancels++
			}
			cMu.Unlock()
		}()
	}
	cwg.Wait()
	close(cErrCh)
	for err := range cErrCh {
		t.Fatalf("[%s] concurrent same-key cancel error: %v", name, err)
	}
	if freshCancels != 1 || replayCancels != 15 {
		t.Fatalf("[%s] expected 1 fresh + 15 replayed cancels, got fresh=%d replay=%d", name, freshCancels, replayCancels)
	}

	// Canceling again with a different key returns ErrScheduleNotPending.
	if _, err := eng.CancelScheduledEntry(ctx, tenant, "sch_future", "idem-cancel-again"); !errors.Is(err, ledger.ErrScheduleNotPending) {
		t.Fatalf("[%s] expected ErrScheduleNotPending on already-canceled schedule, got %v", name, err)
	}

	// Final integrity check passes cleanly.
	recFinal, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !recFinal.Verified {
		t.Fatalf("[%s] final VerifyIntegrity failed: %+v err=%v", name, recFinal, err)
	}
}

func TestBatchAndScheduleSQLitePostgresHTTPAndTamper(t *testing.T) {
	ctx := context.Background()

	// 1. SQLite WAL
	sqPath := filepath.Join(t.TempDir(), "bs.db")
	sq, err := sqlite.Open(ctx, sqPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer sq.Close()
	runBatchScheduleSuite(t, "sqlite", sq, "t_bs_sq")

	// 2. testpgsim with strict lock order + 40001 retries
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true, Inject40001EveryN: 3})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate: %v", err)
	}
	runBatchScheduleSuite(t, "testpgsim", pgSim, "t_bs_sim")
	if sim.RetriesObserved() == 0 {
		t.Fatalf("expected 40001 retries to be exercised on testpgsim")
	}

	// 3. HTTP contract checks
	ts := httptest.NewServer(httpapi.NewHandler(sq))
	defer ts.Close()

	// Effective-dated POST /v1/transfers
	effBody := `{"tenant_id":"t_bs_sq","currency":"USD","effective_at":"2026-03-01T12:00:00Z","legs":[{"account_id":"acct_bob","direction":"debit","amount_minor":50},{"account_id":"acct_alice","direction":"credit","amount_minor":50}]}`
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/transfers", bytes.NewBufferString(effBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "http-eff-xfer-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http eff transfer: %v", err)
	}
	var effEntry ledger.JournalEntry
	_ = json.NewDecoder(resp.Body).Decode(&effEntry)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || effEntry.EffectiveAt == nil {
		t.Fatalf("expected 201 with EffectiveAt, got status=%d entry=%+v", resp.StatusCode, effEntry)
	}

	// Spoofed _effective_at without EffectiveAt -> 400
	spoofXfer := `{"tenant_id":"t_bs_sq","currency":"USD","metadata":{"_effective_at":"2020-01-01T00:00:00Z"},"legs":[{"account_id":"acct_bob","direction":"debit","amount_minor":10},{"account_id":"acct_alice","direction":"credit","amount_minor":10}]}`
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/transfers", bytes.NewBufferString(spoofXfer))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "http-spoof-eff")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http spoof transfer: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for spoofed _effective_at metadata, got %d", resp.StatusCode)
	}

	// Client-supplied as_of on POST /v1/scheduled/materialize -> 400
	resp, err = http.Post(ts.URL+"/v1/scheduled/materialize", "application/json", bytes.NewBufferString(`{"tenant_id":"t_bs_sq","as_of":"2099-01-01T00:00:00Z"}`))
	if err != nil {
		t.Fatalf("http materialize as_of: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when client supplies as_of on /v1/scheduled/materialize, got %d", resp.StatusCode)
	}

	// POST /v1/batches + replay -> 201 then 200
	batchBody := `{"tenant_id":"t_bs_sq","entries":[{"currency":"USD","legs":[{"account_id":"acct_bob","direction":"debit","amount_minor":20},{"account_id":"acct_alice","direction":"credit","amount_minor":20}]}]}`
	for i, wantStatus := range []int{http.StatusCreated, http.StatusOK} {
		r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/batches", bytes.NewBufferString(batchBody))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", "http-batch-1")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatalf("http batch %d: %v", i, err)
		}
		_ = res.Body.Close()
		if res.StatusCode != wantStatus {
			t.Fatalf("http batch %d: got %d want %d", i, res.StatusCode, wantStatus)
		}
	}

	// POST /v1/scheduled + POST /v1/scheduled/{id}/cancel + 404/409
	schedBody := fmt.Sprintf(`{"tenant_id":"t_bs_sq","schedule_id":"http_sch_1","currency":"USD","effective_at":%q,"legs":[{"account_id":"acct_bob","direction":"debit","amount_minor":30},{"account_id":"acct_alice","direction":"credit","amount_minor":30}]}`, time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano))
	r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/scheduled", bytes.NewBufferString(schedBody))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", "http-sch-create-1")
	resp, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("http schedule create: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on /v1/scheduled, got %d", resp.StatusCode)
	}

	// Duplicate schedule_id under different key -> 409
	r, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/scheduled", bytes.NewBufferString(schedBody))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", "http-sch-create-dup")
	resp, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("http schedule dup: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate schedule_id, got %d", resp.StatusCode)
	}

	// Cancel unknown schedule -> 404
	r, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/scheduled/does_not_exist/cancel", bytes.NewBufferString(`{"tenant_id":"t_bs_sq"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", "http-sch-cancel-404")
	resp, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatalf("http schedule cancel 404: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on unknown schedule cancel, got %d", resp.StatusCode)
	}

	// Cancel http_sch_1 -> 200, replay -> 200 with X-Idempotent-Replay: true
	for i, wantReplay := range []string{"false", "true"} {
		r, _ = http.NewRequest(http.MethodPost, ts.URL+"/v1/scheduled/http_sch_1/cancel", bytes.NewBufferString(`{"tenant_id":"t_bs_sq"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", "http-sch-cancel-1")
		resp, err = http.DefaultClient.Do(r)
		if err != nil {
			t.Fatalf("http schedule cancel %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Idempotent-Replay") != wantReplay {
			t.Fatalf("http schedule cancel %d: status=%d replay=%q want %q", i, resp.StatusCode, resp.Header.Get("X-Idempotent-Replay"), wantReplay)
		}
	}

	// 4. Two-way effective-date & watermark tamper proofs (SQLite + testpgsim + live PG).
	dir := t.TempDir()
	tampOrigPath := filepath.Join(dir, "eff_orig.db")
	tampOrig, err := sqlite.Open(ctx, tampOrigPath)
	if err != nil {
		t.Fatalf("open tampOrig: %v", err)
	}
	setupBatchScheduleAccounts(t, tampOrig, "t_eff_tamp")
	effTs := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	effPost, err := tampOrig.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_eff_tamp", IdempotencyKey: "eff-target", Currency: "USD",
		EffectiveAt: &effTs,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil {
		t.Fatalf("effPost: %v", err)
	}
	// Watermark & effective_dates triggers reject UPDATE and DELETE.
	if _, err := tampOrig.DB().ExecContext(ctx, `UPDATE tenant_schema_watermarks SET effective_date_enforced_from_seq = 99 WHERE tenant_id = 't_eff_tamp'`); err == nil {
		t.Fatalf("expected trigger to reject UPDATE on tenant_schema_watermarks")
	}
	if _, err := tampOrig.DB().ExecContext(ctx, `DELETE FROM tenant_schema_watermarks WHERE tenant_id = 't_eff_tamp'`); err == nil {
		t.Fatalf("expected trigger to reject DELETE on tenant_schema_watermarks")
	}
	if _, err := tampOrig.DB().ExecContext(ctx, `UPDATE journal_entry_effective_dates SET effective_ns = 123 WHERE tenant_id = 't_eff_tamp'`); err == nil {
		t.Fatalf("expected trigger to reject UPDATE on journal_entry_effective_dates")
	}
	if _, err := tampOrig.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	_ = tampOrig.Close()

	// Tamper A: alter effective_ns -> ErrIntegrityViolation (CorruptedSeq == effPost.Seq)
	altPath := filepath.Join(dir, "eff_alt.db")
	copyFile(t, tampOrigPath, altPath)
	rawAlt, _ := sql.Open("sqlite", altPath)
	if _, err := rawAlt.ExecContext(ctx, `
		DROP TRIGGER trg_effective_dates_no_update;
		UPDATE journal_entry_effective_dates SET effective_ns = effective_ns + 1000 WHERE tenant_id = 't_eff_tamp' AND entry_seq = ?;
	`, int64(effPost.Seq)); err != nil {
		t.Fatalf("alter effective_ns: %v", err)
	}
	_ = rawAlt.Close()
	altStore, err := sqlite.Open(ctx, altPath)
	if err != nil {
		t.Fatalf("reopen altStore: %v", err)
	}
	if rec, err := altStore.VerifyIntegrity(ctx, "t_eff_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != effPost.Seq {
		t.Fatalf("SQLite altered effective_ns: want CorruptedSeq=%d, got rec=%+v err=%v", effPost.Seq, rec, err)
	}
	_ = altStore.Close()

	// Tamper B: delete companion effective_dates row -> ErrIntegrityViolation (CorruptedSeq == effPost.Seq)
	delPath := filepath.Join(dir, "eff_del.db")
	copyFile(t, tampOrigPath, delPath)
	rawDel, _ := sql.Open("sqlite", delPath)
	if _, err := rawDel.ExecContext(ctx, `
		DROP TRIGGER trg_effective_dates_no_delete;
		DELETE FROM journal_entry_effective_dates WHERE tenant_id = 't_eff_tamp' AND entry_seq = ?;
	`, int64(effPost.Seq)); err != nil {
		t.Fatalf("delete effective_dates: %v", err)
	}
	_ = rawDel.Close()
	delStore, err := sqlite.Open(ctx, delPath)
	if err != nil {
		t.Fatalf("reopen delStore: %v", err)
	}
	if rec, err := delStore.VerifyIntegrity(ctx, "t_eff_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != effPost.Seq {
		t.Fatalf("SQLite deleted effective_dates: want CorruptedSeq=%d, got rec=%+v err=%v", effPost.Seq, rec, err)
	}
	_ = delStore.Close()

	// testpgsim effective-date & watermark tamper proofs.
	simTamp := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer simTamp.Close()
	pgTamp := postgres.NewWithPool(simTamp)
	_ = pgTamp.Migrate(ctx)
	setupBatchScheduleAccounts(t, pgTamp, "t_eff_sim")
	simEff, err := pgTamp.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_eff_sim", IdempotencyKey: "eff-sim-1", Currency: "USD",
		EffectiveAt: &effTs,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil {
		t.Fatalf("simEff: %v", err)
	}
	if _, err := simTamp.Exec(ctx, `UPDATE tenant_schema_watermarks SET effective_date_enforced_from_seq = $1 WHERE tenant_id = $2`, int64(99), "t_eff_sim"); err == nil {
		t.Fatalf("expected sim trigger to block watermark update")
	}
	simTamp.SetTriggersEnabled(false)
	if _, err := simTamp.Exec(ctx, `UPDATE journal_entry_effective_dates SET effective_ns = $1 WHERE tenant_id = $2 AND entry_seq = $3`, effTs.UnixNano()+500, "t_eff_sim", int64(simEff.Seq)); err != nil {
		t.Fatalf("sim alter effective_ns: %v", err)
	}
	simTamp.SetTriggersEnabled(true)
	if rec, err := pgTamp.VerifyIntegrity(ctx, "t_eff_sim"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != simEff.Seq {
		t.Fatalf("sim altered effective_ns: want CorruptedSeq=%d, got rec=%+v err=%v", simEff.Seq, rec, err)
	}
	simTamp.SetTriggersEnabled(false)
	if _, err := simTamp.Exec(ctx, `DELETE FROM journal_entry_effective_dates WHERE tenant_id = $1 AND entry_seq = $2`, "t_eff_sim", int64(simEff.Seq)); err != nil {
		t.Fatalf("sim delete effective_dates: %v", err)
	}
	simTamp.SetTriggersEnabled(true)
	if rec, err := pgTamp.VerifyIntegrity(ctx, "t_eff_sim"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != simEff.Seq {
		t.Fatalf("sim deleted effective_dates: want CorruptedSeq=%d, got rec=%+v err=%v", simEff.Seq, rec, err)
	}

	// 5. Live PostgreSQL when DATABASE_URL is configured.
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_bs_live_%d", time.Now().UnixNano())
		runBatchScheduleSuite(t, "live-postgres", live, tenant)

		// Verify immutability triggers on journal_entry_effective_dates and tenant_schema_watermarks.
		if _, err := live.Pool().Exec(ctx, `UPDATE tenant_schema_watermarks SET effective_date_enforced_from_seq = 999 WHERE tenant_id = $1`, tenant); err == nil {
			t.Fatalf("expected live PG trigger to block watermark UPDATE")
		}
		if _, err := live.Pool().Exec(ctx, `TRUNCATE journal_entry_effective_dates`); err == nil {
			t.Fatalf("expected live PG trigger to block effective_dates TRUNCATE")
		}
	}
}
