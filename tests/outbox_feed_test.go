package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

type fullOutboxEngine interface {
	ledger.Engine
	ledger.FXEngine
	ledger.BatchEngine
	ledger.ScheduleEngine
	ledger.OutboxEngine
}

func runOutboxLifecycleSuite(t *testing.T, name string, eng fullOutboxEngine, tenant string) {
	t.Helper()
	ctx := context.Background()

	// 1. Exercise ALL 12 outbox event types + replays + rejected overdrafts (replays/errors emit 0 events).
	setupFXAccounts(t, eng, tenant, false) // 10 CreateAccount + 2 seed PostTransfer = 12 events

	// Replay seed-usd -> 0 new events.
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "seed-usd", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury_usd", Direction: ledger.Debit, AmountMinor: 2_000_000},
			{AccountID: "acct_alice_usd", Direction: ledger.Credit, AmountMinor: 1_000_000},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 900_000},
			{AccountID: "acct_fx_rounding_usd", Direction: ledger.Credit, AmountMinor: 100_000},
		},
	}); err != nil {
		t.Fatalf("[%s] replay seed-usd: %v", name, err)
	}
	// Overdraft -> 0 new events.
	if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "ob-overdraft", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 99_000_000},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 99_000_000},
		},
	}); !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("[%s] expected ErrInsufficientFunds, got %v", name, err)
	}

	// Hold placed + captured (2 events).
	hCap, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: tenant, HoldID: "ob_h_cap", IdempotencyKey: "ob-h-cap",
		DebitAccountID: "acct_alice_usd", CreditAccountID: "acct_fx_clearing_usd",
		Currency: "USD", AmountMinor: 500, ExpiresAt: time.Now().UTC().Add(10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("[%s] PlaceHold cap: %v", name, err)
	}
	if _, err := eng.CaptureHold(ctx, ledger.CaptureCommand{
		TenantID: tenant, HoldID: hCap.HoldID, IdempotencyKey: "ob-cap-1", AmountMinor: 400,
	}); err != nil {
		t.Fatalf("[%s] CaptureHold: %v", name, err)
	}

	// Hold placed + voided (2 events).
	hVoid, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: tenant, HoldID: "ob_h_void", IdempotencyKey: "ob-h-void",
		DebitAccountID: "acct_alice_usd", CreditAccountID: "acct_fx_clearing_usd",
		Currency: "USD", AmountMinor: 300, ExpiresAt: time.Now().UTC().Add(10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("[%s] PlaceHold void: %v", name, err)
	}
	if _, err := eng.VoidHold(ctx, tenant, hVoid.HoldID, "ob-void-1"); err != nil {
		t.Fatalf("[%s] VoidHold: %v", name, err)
	}

	// Hold placed + expired sweep (2 events).
	if _, err := eng.PlaceHold(ctx, ledger.HoldCommand{
		TenantID: tenant, HoldID: "ob_h_exp", IdempotencyKey: "ob-h-exp",
		DebitAccountID: "acct_alice_usd", CreditAccountID: "acct_fx_clearing_usd",
		Currency: "USD", AmountMinor: 200, ExpiresAt: time.Now().UTC().Add(15 * time.Millisecond),
	}); err != nil {
		t.Fatalf("[%s] PlaceHold exp: %v", name, err)
	}
	time.Sleep(25 * time.Millisecond)
	if swept, err := eng.SweepExpiredHolds(ctx, time.Now().UTC(), 100); err != nil || swept < 1 {
		t.Fatalf("[%s] SweepExpiredHolds: swept=%d err=%v", name, swept, err)
	}

	// FX conversion (1 event).
	if _, err := eng.ConvertFX(ctx, ledger.FXConvertCommand{
		TenantID: tenant, IdempotencyKey: "ob-fx-1",
		SourceAccountID: "acct_alice_usd", SourceClearingAccountID: "acct_fx_clearing_usd",
		FeeAccountID: "acct_fx_fee_usd", DestClearingAccountID: "acct_fx_clearing_eur",
		DestAccountID: "acct_alice_eur", RoundingAccountID: "acct_fx_rounding_eur",
		SourceCurrency: "USD", DestCurrency: "EUR", SourceAmountMinor: 110, FeeMinor: 10,
		RateNum: 92, RateDen: 100, RoundingMode: ledger.RoundingHalfEven,
	}); err != nil {
		t.Fatalf("[%s] ConvertFX: %v", name, err)
	}

	// Batch posted (1 event).
	eff := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	if _, err := eng.PostBatch(ctx, ledger.BatchCommand{
		TenantID: tenant, IdempotencyKey: "ob-batch-1",
		Entries: []ledger.BatchEntrySpec{
			{Currency: "USD", EffectiveAt: &eff, Legs: []ledger.Leg{
				{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 100},
				{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 100},
			}},
		},
	}); err != nil {
		t.Fatalf("[%s] PostBatch: %v", name, err)
	}

	// Scheduled: 1 due funded (created + materialized), 1 due underfunded (created + failed), 1 future canceled (created + canceled) = 6 events.
	due := time.Now().UTC().Add(-time.Minute)
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "ob_sch_ok", IdempotencyKey: "ob-sch-ok",
		Currency: "USD", EffectiveAt: due,
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 50},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 50},
		},
	}); err != nil {
		t.Fatalf("[%s] ScheduleEntry ok: %v", name, err)
	}
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "ob_sch_fail", IdempotencyKey: "ob-sch-fail",
		Currency: "USD", EffectiveAt: due,
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 50_000_000},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 50_000_000},
		},
	}); err != nil {
		t.Fatalf("[%s] ScheduleEntry fail: %v", name, err)
	}
	if _, err := eng.ScheduleEntry(ctx, ledger.ScheduledEntryCommand{
		TenantID: tenant, ScheduleID: "ob_sch_cancel", IdempotencyKey: "ob-sch-cancel",
		Currency: "USD", EffectiveAt: time.Now().UTC().Add(time.Hour),
		Legs: []ledger.Leg{
			{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 50},
			{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 50},
		},
	}); err != nil {
		t.Fatalf("[%s] ScheduleEntry cancel: %v", name, err)
	}
	if mr, err := eng.MaterializeScheduledEntries(ctx, tenant, time.Now().UTC(), 10); err != nil || mr.Posted != 1 || mr.Failed != 1 {
		t.Fatalf("[%s] MaterializeScheduledEntries: %+v err=%v", name, mr, err)
	}
	if _, err := eng.CancelScheduledEntry(ctx, tenant, "ob_sch_cancel", "ob-cancel-1"); err != nil {
		t.Fatalf("[%s] CancelScheduledEntry: %v", name, err)
	}

	// Read full outbox page and assert exact 26 contiguous events covering all 12 event types.
	page, err := eng.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: tenant, Limit: 200})
	if err != nil {
		t.Fatalf("[%s] ReadOutbox: %v", name, err)
	}
	const wantInitialEvents = 26
	if len(page.Events) != wantInitialEvents || page.HeadEventSeq != wantInitialEvents || page.HasMore {
		t.Fatalf("[%s] expected %d contiguous outbox events, got len=%d head=%d hasMore=%v", name, wantInitialEvents, len(page.Events), page.HeadEventSeq, page.HasMore)
	}
	seenTypes := make(map[string]int)
	for i, ev := range page.Events {
		if ev.EventSeq != uint64(i+1) {
			t.Fatalf("[%s] outbox gap at index %d: got seq=%d", name, i, ev.EventSeq)
		}
		seenTypes[ev.EventType]++
	}
	for _, et := range []string{
		ledger.EventAccountCreated, ledger.EventTransferPosted,
		ledger.EventHoldPlaced, ledger.EventHoldCaptured, ledger.EventHoldVoided, ledger.EventHoldExpired,
		ledger.EventFXConverted, ledger.EventBatchPosted,
		ledger.EventScheduledCreated, ledger.EventScheduledMaterialized, ledger.EventScheduledFailed, ledger.EventScheduledCanceled,
	} {
		if seenTypes[et] == 0 {
			t.Fatalf("[%s] missing expected outbox event_type %q", name, et)
		}
	}

	// 2. Consumer checkpoint ack monotonicity, out-of-range 422 rejection, and consumer resume.
	if _, err := eng.AckOutbox(ctx, tenant, "worker-a", wantInitialEvents+1); !errors.Is(err, ledger.ErrOutboxSeqOutOfRange) {
		t.Fatalf("[%s] expected ErrOutboxSeqOutOfRange on ack > head, got %v", name, err)
	}
	// Concurrent out-of-order AckOutbox calls (5, 9, 3, 9, 7, 14, 2) must end strictly at max=14.
	var ackWG sync.WaitGroup
	ackSeqs := []uint64{5, 9, 3, 9, 7, 14, 2, 11, 14, 1}
	ackErrs := make(chan error, len(ackSeqs))
	for _, seq := range ackSeqs {
		ackWG.Add(1)
		go func(s uint64) {
			defer ackWG.Done()
			if _, err := eng.AckOutbox(ctx, tenant, "worker-a", s); err != nil {
				ackErrs <- err
			}
		}(seq)
	}
	ackWG.Wait()
	close(ackErrs)
	for err := range ackErrs {
		t.Fatalf("[%s] concurrent AckOutbox error: %v", name, err)
	}
	cpCheck, err := eng.AckOutbox(ctx, tenant, "worker-a", 4) // regression attempt must keep 14
	if err != nil || cpCheck.LastAckedSeq != 14 || cpCheck.Lag != wantInitialEvents-14 {
		t.Fatalf("[%s] monotonic checkpoint failed: %+v err=%v", name, cpCheck, err)
	}
	resumed, err := eng.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: tenant, ConsumerID: "worker-a", Limit: 5})
	if err != nil || len(resumed.Events) != 5 || resumed.Events[0].EventSeq != 15 || !resumed.HasMore || resumed.NextSeq != 19 {
		t.Fatalf("[%s] consumer resume pagination mismatch: %+v err=%v", name, resumed, err)
	}

	// Event-type filter.
	fxOnly, err := eng.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: tenant, EventTypes: []string{ledger.EventFXConverted}})
	if err != nil || len(fxOnly.Events) != 1 || fxOnly.Events[0].EventType != ledger.EventFXConverted {
		t.Fatalf("[%s] event_type filter mismatch: %+v err=%v", name, fxOnly, err)
	}

	// 3. 32 concurrent writers + concurrent ReadOutbox pollers observe strictly contiguous 1..N with 0 gaps.
	var stopPoll atomic.Bool
	var writerWG, pollerWG sync.WaitGroup
	errCh := make(chan error, 64)
	for w := 0; w < 32; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			for i := 0; i < 4; i++ {
				if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
					TenantID: tenant, IdempotencyKey: fmt.Sprintf("ob-conc-%d-%d", wid, i), Currency: "USD",
					Legs: []ledger.Leg{
						{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 1},
						{AccountID: "acct_fx_clearing_usd", Direction: ledger.Credit, AmountMinor: 1},
					},
				}); err != nil {
					errCh <- fmt.Errorf("writer %d-%d: %w", wid, i, err)
					return
				}
			}
		}(w)
	}
	for p := 0; p < 2; p++ {
		pollerWG.Add(1)
		go func(pid int) {
			defer pollerWG.Done()
			var seen uint64
			for {
				pg, err := eng.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: tenant, AfterSeq: seen, Limit: 50})
				if err != nil {
					errCh <- fmt.Errorf("poller %d: %w", pid, err)
					return
				}
				for _, ev := range pg.Events {
					if ev.EventSeq != seen+1 {
						errCh <- fmt.Errorf("poller %d observed skipped sequence: want %d got %d", pid, seen+1, ev.EventSeq)
						return
					}
					seen = ev.EventSeq
				}
				if len(pg.Events) == 0 {
					if stopPoll.Load() {
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		}(p)
	}
	writerWG.Wait()
	stopPoll.Store(true)
	pollerWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("[%s] concurrent outbox error: %v", name, err)
	}

	// Verify full chain + outbox integrity after concurrent burst.
	wantTotal := uint64(wantInitialEvents + 32*4)
	rec, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !rec.Verified || rec.OutboxEventsChecked != wantTotal || rec.OutboxHeadSeq != wantTotal || rec.OutboxHeadHash == "" {
		t.Fatalf("[%s] final VerifyIntegrity failed: %+v err=%v", name, rec, err)
	}
}

func TestOutboxFeedSQLitePostgresHTTPAndTamper(t *testing.T) {
	ctx := context.Background()

	// 1. SQLite WAL
	sqPath := filepath.Join(t.TempDir(), "outbox.db")
	sq, err := sqlite.Open(ctx, sqPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer sq.Close()
	runOutboxLifecycleSuite(t, "sqlite", sq, "t_ob_sq")

	// 2. testpgsim (Level-4 lock hierarchy + 40001 retries)
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true, Inject40001EveryN: 5})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate: %v", err)
	}
	runOutboxLifecycleSuite(t, "testpgsim", pgSim, "t_ob_sim")
	if sim.RetriesObserved() == 0 {
		t.Fatalf("expected 40001 retries to be exercised on testpgsim")
	}

	// 3. HTTP endpoints GET /v1/outbox and POST /v1/outbox/ack
	ts := httptest.NewServer(httpapi.NewHandler(sq))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/v1/outbox?tenant_id=t_ob_sq&limit=5")
	if err != nil {
		t.Fatalf("GET /v1/outbox: %v", err)
	}
	var httpPage ledger.OutboxPage
	_ = json.NewDecoder(resp.Body).Decode(&httpPage)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(httpPage.Events) != 5 || !httpPage.HasMore {
		t.Fatalf("unexpected GET /v1/outbox response: status=%d page=%+v", resp.StatusCode, httpPage)
	}

	// POST /v1/outbox/ack with ack_seq > head -> 422 Unprocessable Entity
	resp, err = http.Post(ts.URL+"/v1/outbox/ack", "application/json", bytes.NewBufferString(`{"tenant_id":"t_ob_sq","consumer_id":"http-c1","ack_seq":999999}`))
	if err != nil {
		t.Fatalf("POST /v1/outbox/ack 422: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on out-of-range ack_seq, got %d", resp.StatusCode)
	}

	// Valid POST /v1/outbox/ack -> 200 OK
	resp, err = http.Post(ts.URL+"/v1/outbox/ack", "application/json", bytes.NewBufferString(`{"tenant_id":"t_ob_sq","consumer_id":"http-c1","ack_seq":10}`))
	if err != nil {
		t.Fatalf("POST /v1/outbox/ack 200: %v", err)
	}
	var cp ledger.OutboxCheckpoint
	_ = json.NewDecoder(resp.Body).Decode(&cp)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || cp.LastAckedSeq != 10 {
		t.Fatalf("expected 200 ack=10, got status=%d cp=%+v", resp.StatusCode, cp)
	}

	// 4. Tamper proofs:
	//    (a) Trigger rejects UPDATE/DELETE on outbox_events
	//    (b) Rewriting BOTH payload_json AND event_hash on interior event breaks successor prev_event_hash
	//    (c) Raising tenant_schema_watermarks + deleting effective_date row STILL fails via outbox watermark binding!
	dir := t.TempDir()
	origPath := filepath.Join(dir, "ob_tamp_orig.db")
	orig, err := sqlite.Open(ctx, origPath)
	if err != nil {
		t.Fatalf("open ob_tamp_orig: %v", err)
	}
	setupBatchScheduleAccounts(t, orig, "t_ob_tamp")
	effTs := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	effEntry, err := orig.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_ob_tamp", IdempotencyKey: "ob-eff-1", Currency: "USD", EffectiveAt: &effTs,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil {
		t.Fatalf("effEntry: %v", err)
	}
	if _, err := orig.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_ob_tamp", IdempotencyKey: "ob-tail-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 50},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 50},
		},
	}); err != nil {
		t.Fatalf("tailEntry: %v", err)
	}
	if _, err := orig.DB().ExecContext(ctx, `UPDATE outbox_events SET payload_json = '{}' WHERE tenant_id = 't_ob_tamp'`); err == nil {
		t.Fatalf("expected SQLite trigger to block UPDATE on outbox_events")
	}
	if _, err := orig.DB().ExecContext(ctx, `DELETE FROM outbox_events WHERE tenant_id = 't_ob_tamp'`); err == nil {
		t.Fatalf("expected SQLite trigger to block DELETE on outbox_events")
	}
	obPage, err := orig.ReadOutbox(ctx, ledger.OutboxReadRequest{TenantID: "t_ob_tamp", Limit: 100})
	if err != nil || len(obPage.Events) < 3 {
		t.Fatalf("read ob_tamp outbox: %+v err=%v", obPage, err)
	}
	interiorEv := obPage.Events[len(obPage.Events)-2]
	if _, err := orig.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	_ = orig.Close()

	// Tamper A: Rewrite BOTH payload_json AND recomputed event_hash on interior event -> breaks next event's prev_event_hash!
	intPath := filepath.Join(dir, "ob_tamp_interior.db")
	copyFile(t, origPath, intPath)
	prevBytes, _ := hex.DecodeString(interiorEv.PrevEventHash)
	var prevArr [32]byte
	copy(prevArr[:], prevBytes)
	forgedPayload := []byte(`{"forged":true}`)
	forgedHash := ledger.ComputeOutboxEventHash(
		interiorEv.EventSeq, prevArr, interiorEv.EventID, interiorEv.TenantID,
		interiorEv.EventType, interiorEv.ResourceID, interiorEv.JournalSeq,
		interiorEv.CommittedAt.UnixNano(), forgedPayload,
	)
	rawInt, _ := sql.Open("sqlite", intPath)
	if _, err := rawInt.ExecContext(ctx, `
		DROP TRIGGER trg_outbox_events_no_update;
		UPDATE outbox_events SET payload_json = ?, event_hash = ? WHERE tenant_id = 't_ob_tamp' AND event_seq = ?;
	`, string(forgedPayload), forgedHash[:], int64(interiorEv.EventSeq)); err != nil {
		t.Fatalf("tamper interior outbox event: %v", err)
	}
	_ = rawInt.Close()
	intStore, err := sqlite.Open(ctx, intPath)
	if err != nil {
		t.Fatalf("reopen intStore: %v", err)
	}
	if rec, err := intStore.VerifyIntegrity(ctx, "t_ob_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) || rec.CorruptedSeq != interiorEv.EventSeq+1 {
		t.Fatalf("interior outbox rewrite: expected ErrIntegrityViolation at successor seq=%d, got rec=%+v err=%v", interiorEv.EventSeq+1, rec, err)
	}
	_ = intStore.Close()

	// Tamper B: Raise watermark above effEntry.Seq AND delete effective_date row -> caught by outbox watermark binding!
	wmPath := filepath.Join(dir, "ob_tamp_wm.db")
	copyFile(t, origPath, wmPath)
	rawWM, _ := sql.Open("sqlite", wmPath)
	if _, err := rawWM.ExecContext(ctx, `
		DROP TRIGGER trg_schema_watermarks_no_update;
		DROP TRIGGER trg_effective_dates_no_delete;
		UPDATE tenant_schema_watermarks SET effective_date_enforced_from_seq = 999 WHERE tenant_id = 't_ob_tamp';
		DELETE FROM journal_entry_effective_dates WHERE tenant_id = 't_ob_tamp' AND entry_seq = ?;
	`, int64(effEntry.Seq)); err != nil {
		t.Fatalf("tamper watermark + effective_date: %v", err)
	}
	_ = rawWM.Close()
	wmStore, err := sqlite.Open(ctx, wmPath)
	if err != nil {
		t.Fatalf("reopen wmStore: %v", err)
	}
	if rec, err := wmStore.VerifyIntegrity(ctx, "t_ob_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) {
		t.Fatalf("raised watermark + deleted effective_date must still fail VerifyIntegrity, got rec=%+v err=%v", rec, err)
	}
	_ = wmStore.Close()

	// testpgsim interior rewrite + watermark tamper check.
	simTamp := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer simTamp.Close()
	pgTamp := postgres.NewWithPool(simTamp)
	_ = pgTamp.Migrate(ctx)
	setupBatchScheduleAccounts(t, pgTamp, "t_ob_sim_tamp")
	simEff, err := pgTamp.PostTransfer(ctx, ledger.PostCommand{
		TenantID: "t_ob_sim_tamp", IdempotencyKey: "sim-ob-eff", Currency: "USD", EffectiveAt: &effTs,
		Legs: []ledger.Leg{
			{AccountID: "acct_bob", Direction: ledger.Debit, AmountMinor: 100},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 100},
		},
	})
	if err != nil {
		t.Fatalf("simEff: %v", err)
	}
	simTamp.SetTriggersEnabled(false)
	if _, err := simTamp.Exec(ctx, `UPDATE tenant_schema_watermarks SET effective_date_enforced_from_seq = $1 WHERE tenant_id = $2`, int64(999), "t_ob_sim_tamp"); err != nil {
		t.Fatalf("sim raise watermark: %v", err)
	}
	if _, err := simTamp.Exec(ctx, `DELETE FROM journal_entry_effective_dates WHERE tenant_id = $1 AND entry_seq = $2`, "t_ob_sim_tamp", int64(simEff.Seq)); err != nil {
		t.Fatalf("sim delete eff: %v", err)
	}
	simTamp.SetTriggersEnabled(true)
	if rec, err := pgTamp.VerifyIntegrity(ctx, "t_ob_sim_tamp"); !errors.Is(err, ledger.ErrIntegrityViolation) {
		t.Fatalf("testpgsim raised watermark must fail VerifyIntegrity, got rec=%+v err=%v", rec, err)
	}

	// 5. Live PostgreSQL when DATABASE_URL is configured.
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_ob_live_%d", time.Now().UnixNano())
		runOutboxLifecycleSuite(t, "live-postgres", live, tenant)

		if _, err := live.Pool().Exec(ctx, `UPDATE outbox_events SET payload_json = '{}' WHERE tenant_id = $1`, tenant); err == nil {
			t.Fatalf("expected live PG trigger to reject UPDATE on outbox_events")
		}
		if _, err := live.Pool().Exec(ctx, `TRUNCATE outbox_events`); err == nil {
			t.Fatalf("expected live PG trigger to reject TRUNCATE on outbox_events")
		}
	}
}
