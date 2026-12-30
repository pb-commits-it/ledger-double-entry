package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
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

type pitAuditEngine interface {
	ledger.Engine
	ledger.PointInTimeAuditEngine
}

func runPointInTimeAndProofSuite(t *testing.T, name string, eng pitAuditEngine, tenant string) {
	t.Helper()
	ctx := context.Background()

	for _, a := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_treasury_usd", Name: "USD Treasury", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice_usd", Name: "Alice USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_bob_usd", Name: "Bob USD", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_treasury_eur", Name: "EUR Treasury", Currency: "EUR", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice_eur", Name: "Alice EUR", Currency: "EUR", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := eng.CreateAccount(ctx, a); err != nil {
			t.Fatalf("[%s] CreateAccount(%s): %v", name, a.AccountID, err)
		}
	}

	// Post 8 entries across USD and EUR with distinct timestamps.
	// Entry 7 is backdated via effective_at to BEFORE entry 3!
	committed := make([]ledger.JournalEntry, 0, 8)
	post := func(idem, curr, deb, cred string, amt int64, eff *time.Time) ledger.JournalEntry {
		e, err := eng.PostTransfer(ctx, ledger.PostCommand{
			TenantID: tenant, IdempotencyKey: idem, Currency: curr, EffectiveAt: eff,
			Legs: []ledger.Leg{
				{AccountID: deb, Direction: ledger.Debit, AmountMinor: amt},
				{AccountID: cred, Direction: ledger.Credit, AmountMinor: amt},
			},
		})
		if err != nil {
			t.Fatalf("[%s] PostTransfer(%s): %v", name, idem, err)
		}
		committed = append(committed, e)
		time.Sleep(2 * time.Millisecond)
		return e
	}

	// seq 1: seed USD 10,000 -> Alice
	post("pit-1", "USD", "acct_treasury_usd", "acct_alice_usd", 10_000, nil)
	// seq 2: seed EUR 5,000 -> Alice EUR
	post("pit-2", "EUR", "acct_treasury_eur", "acct_alice_eur", 5_000, nil)
	// Capture timestamp strictly between seq 2 and seq 3 for backdated entry 7!
	backdateTs := committed[1].CommittedAt.Add(time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	// seq 3: Alice -> Bob 1,000 USD
	post("pit-3", "USD", "acct_alice_usd", "acct_bob_usd", 1_000, nil)
	// seq 4: Alice -> Bob 500 USD
	post("pit-4", "USD", "acct_alice_usd", "acct_bob_usd", 500, nil)
	// seq 5: Alice -> Bob 250 USD
	post("pit-5", "USD", "acct_alice_usd", "acct_bob_usd", 250, nil)
	// seq 6: Alice -> Bob 100 USD
	post("pit-6", "USD", "acct_alice_usd", "acct_bob_usd", 100, nil)
	// seq 7: BACKDATED effective_at (between seq 2 and seq 3): Alice -> Bob 777 USD
	post("pit-7", "USD", "acct_alice_usd", "acct_bob_usd", 777, &backdateTs)
	// seq 8: Alice -> Bob 50 USD
	post("pit-8", "USD", "acct_alice_usd", "acct_bob_usd", 50, nil)

	// Verify committed_ns is strictly non-decreasing.
	for i := 1; i < len(committed); i++ {
		if committed[i].CommittedAt.Before(committed[i-1].CommittedAt) {
			t.Fatalf("[%s] non-monotonic committed_at at seq %d", name, i+1)
		}
	}

	acctMap := func(snap ledger.TrialBalanceSnapshot) map[string]ledger.AccountTrialSnapshot {
		m := make(map[string]ledger.AccountTrialSnapshot, len(snap.Accounts))
		for _, a := range snap.Accounts {
			m[a.AccountID] = a
		}
		return m
	}

	// 1. as_of_seq = 3 -> Alice USD = 9,000, Bob USD = 1,000, Alice EUR = 5,000.
	seq3 := uint64(3)
	snapSeq3, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfSeq: &seq3})
	if err != nil {
		t.Fatalf("[%s] GetTrialBalanceAt(seq=3): %v", name, err)
	}
	if snapSeq3.Mode != ledger.TrialBalanceModeSeq || snapSeq3.CutSeq != 3 || snapSeq3.CutHash != committed[2].EntryHash || snapSeq3.EntriesIncluded != 3 {
		t.Fatalf("[%s] unexpected seq=3 snapshot metadata: %+v", name, snapSeq3)
	}
	m3 := acctMap(snapSeq3)
	if m3["acct_alice_usd"].PostedNormal != 9_000 || m3["acct_bob_usd"].PostedNormal != 1_000 || m3["acct_alice_eur"].PostedNormal != 5_000 {
		t.Fatalf("[%s] unexpected seq=3 balances: %+v", name, m3)
	}

	// 2. as_of_committed_at = committed[2].CommittedAt -> exact cut_seq = 3.
	ts3 := committed[2].CommittedAt
	snapComm3, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfCommittedAt: &ts3})
	if err != nil || snapComm3.CutSeq != 3 || acctMap(snapComm3)["acct_bob_usd"].PostedNormal != 1_000 {
		t.Fatalf("[%s] as_of_committed_at(seq3) mismatch: snap=%+v err=%v", name, snapComm3, err)
	}

	// as_of_committed_at before seq 1 -> cut_seq = 0, all balances 0.
	beforeAll := committed[0].CommittedAt.Add(-time.Second)
	snapZero, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfCommittedAt: &beforeAll})
	if err != nil || snapZero.CutSeq != 0 || snapZero.EntriesIncluded != 0 || acctMap(snapZero)["acct_alice_usd"].PostedNormal != 0 {
		t.Fatalf("[%s] as_of_committed_at(beforeAll) mismatch: snap=%+v err=%v", name, snapZero, err)
	}

	// 3. as_of_effective_at = backdateTs -> includes seq 1, seq 2, AND backdated seq 7 (777), excludes seq 3..6 and seq 8!
	snapEff, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfEffectiveAt: &backdateTs})
	if err != nil {
		t.Fatalf("[%s] GetTrialBalanceAt(effective_at): %v", name, err)
	}
	if snapEff.Mode != ledger.TrialBalanceModeEffectiveAt || snapEff.EntriesIncluded != 3 {
		t.Fatalf("[%s] unexpected effective_at snapshot: %+v", name, snapEff)
	}
	mEff := acctMap(snapEff)
	if mEff["acct_alice_usd"].PostedNormal != 9_223 || mEff["acct_bob_usd"].PostedNormal != 777 || mEff["acct_alice_eur"].PostedNormal != 5_000 {
		t.Fatalf("[%s] unexpected effective_at balances: %+v", name, mEff)
	}

	// 4. Conflicting query selectors -> ErrInvalidInput; as_of_seq=999 -> ErrSequenceOutOfRange.
	if _, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{
		TenantID: tenant, AsOfSeq: &seq3, AsOfCommittedAt: &ts3,
	}); !errors.Is(err, ledger.ErrInvalidInput) {
		t.Fatalf("[%s] expected ErrInvalidInput on conflicting selectors, got %v", name, err)
	}
	seq999 := uint64(999)
	if _, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfSeq: &seq999}); !errors.Is(err, ledger.ErrSequenceOutOfRange) {
		t.Fatalf("[%s] expected ErrSequenceOutOfRange on seq=999, got %v", name, err)
	}

	// 5. Audit proof export (seq=4, up_to_seq=8, anchor_seq=5), pretty-print, verify offline with VerifyIntegrity MerkleRoot.
	receipt, err := eng.VerifyIntegrity(ctx, tenant)
	if err != nil || !receipt.Verified || receipt.MerkleRoot == "" {
		t.Fatalf("[%s] VerifyIntegrity failed or missing MerkleRoot: %+v err=%v", name, receipt, err)
	}
	bundle4, err := eng.ExportAuditProof(ctx, ledger.AuditProofRequest{
		TenantID: tenant, Seq: 4, UpToSeq: 8, AnchorSeq: 5,
	})
	if err != nil {
		t.Fatalf("[%s] ExportAuditProof(4,8,5): %v", name, err)
	}
	if bundle4.MerkleRoot != receipt.MerkleRoot {
		t.Fatalf("[%s] ExportAuditProof MerkleRoot %s != VerifyIntegrity MerkleRoot %s", name, bundle4.MerkleRoot, receipt.MerkleRoot)
	}

	pretty, err := json.MarshalIndent(bundle4, "", "  ")
	if err != nil {
		t.Fatalf("[%s] MarshalIndent bundle4: %v", name, err)
	}
	var decoded4 ledger.AuditProofBundle
	if err := json.Unmarshal(pretty, &decoded4); err != nil {
		t.Fatalf("[%s] Unmarshal bundle4: %v", name, err)
	}
	resRoot, err := ledger.VerifyAuditProofAnchored(decoded4, ledger.AnchorVerifyOptions{ExpectRoot: receipt.MerkleRoot})
	if err != nil || !resRoot.Anchored || !resRoot.Verified {
		t.Fatalf("[%s] VerifyAuditProofAnchored(ExpectRoot) failed: %+v err=%v", name, resRoot, err)
	}
	resAnc4, err := ledger.VerifyAuditProofAnchored(decoded4, ledger.AnchorVerifyOptions{ExpectAnchorRoot: decoded4.AnchorMerkleRoot, ExpectAnchorSeq: 5})
	if err != nil || !resAnc4.Anchored || !resAnc4.Verified {
		t.Fatalf("[%s] expected seq=4 <= anchor=5 to be Anchored, got %+v err=%v", name, resAnc4, err)
	}

	// Export seq=7 with anchor=5 -> ExpectAnchorRoot alone MUST report Anchored=false.
	bundle7, err := eng.ExportAuditProof(ctx, ledger.AuditProofRequest{
		TenantID: tenant, Seq: 7, UpToSeq: 8, AnchorSeq: 5,
	})
	if err != nil {
		t.Fatalf("[%s] ExportAuditProof(7,8,5): %v", name, err)
	}
	resAnc7, err := ledger.VerifyAuditProofAnchored(bundle7, ledger.AnchorVerifyOptions{ExpectAnchorRoot: bundle7.AnchorMerkleRoot})
	if err != nil || !resAnc7.SelfConsistent || resAnc7.Anchored {
		t.Fatalf("[%s] expected seq=7 > anchor=5 to be SelfConsistent but NOT Anchored, got %+v err=%v", name, resAnc7, err)
	}

	// Tamper 1 cent in legs or 1 hex char in inclusion proof -> ErrIntegrityViolation.
	tamperedLegs := decoded4
	tamperedLegs.Entry.Legs = append([]ledger.Leg(nil), decoded4.Entry.Legs...)
	tamperedLegs.Entry.Legs[0].AmountMinor += 1
	if err := ledger.VerifyAuditProof(tamperedLegs); !errors.Is(err, ledger.ErrIntegrityViolation) {
		t.Fatalf("[%s] expected ErrIntegrityViolation on tampered legs, got %v", name, err)
	}
	tamperedProof := decoded4
	tamperedProof.InclusionProof = append([]ledger.MerkleProofStep(nil), decoded4.InclusionProof...)
	origHex := tamperedProof.InclusionProof[0].SiblingHash
	if origHex[0] == 'a' {
		tamperedProof.InclusionProof[0].SiblingHash = "b" + origHex[1:]
	} else {
		tamperedProof.InclusionProof[0].SiblingHash = "a" + origHex[1:]
	}
	if err := ledger.VerifyAuditProof(tamperedProof); !errors.Is(err, ledger.ErrIntegrityViolation) {
		t.Fatalf("[%s] expected ErrIntegrityViolation on tampered inclusion proof, got %v", name, err)
	}

	// 6. Concurrent snapshot consistency test: 16 active writers racing against continuous
	// GetTrialBalanceAt (head/seq/committed_at/effective_at) and ExportAuditProof readers.
	var stopWriters atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < 6 && !stopWriters.Load(); i++ {
				_, err := eng.PostTransfer(ctx, ledger.PostCommand{
					TenantID: tenant, IdempotencyKey: fmt.Sprintf("conc-pit-%d-%d", wid, i), Currency: "USD",
					Legs: []ledger.Leg{
						{AccountID: "acct_alice_usd", Direction: ledger.Debit, AmountMinor: 5},
						{AccountID: "acct_bob_usd", Direction: ledger.Credit, AmountMinor: 5},
					},
				})
				if err != nil {
					errCh <- fmt.Errorf("writer %d-%d: %w", wid, i, err)
					return
				}
			}
		}(w)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for i := 0; i < 12; i++ {
				snapHead, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant})
				if err != nil {
					errCh <- fmt.Errorf("reader %d head: %w", rid, err)
					return
				}
				if snapHead.EntriesIncluded != snapHead.SnapshotHeadSeq {
					errCh <- fmt.Errorf("reader %d head EntriesIncluded=%d != SnapshotHeadSeq=%d", rid, snapHead.EntriesIncluded, snapHead.SnapshotHeadSeq)
					return
				}
				for _, tb := range snapHead.TrialBalances {
					if tb.PostedDebits != tb.PostedCredits {
						errCh <- fmt.Errorf("reader %d head conservation drift: %+v", rid, tb)
						return
					}
				}
				nowTs := time.Now().UTC()
				if _, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfCommittedAt: &nowTs}); err != nil {
					errCh <- fmt.Errorf("reader %d committed_at: %w", rid, err)
					return
				}
				if _, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfEffectiveAt: &nowTs}); err != nil {
					errCh <- fmt.Errorf("reader %d effective_at: %w", rid, err)
					return
				}
				if snapHead.SnapshotHeadSeq > 0 {
					mid := max(uint64(1), snapHead.SnapshotHeadSeq/2)
					if _, err := eng.GetTrialBalanceAt(ctx, ledger.TrialBalanceQuery{TenantID: tenant, AsOfSeq: &mid}); err != nil {
						errCh <- fmt.Errorf("reader %d as_of_seq=%d: %w", rid, mid, err)
						return
					}
					b, err := eng.ExportAuditProof(ctx, ledger.AuditProofRequest{
						TenantID: tenant, Seq: mid, AnchorSeq: 1,
					})
					if err != nil {
						errCh <- fmt.Errorf("reader %d export proof: %w", rid, err)
						return
					}
					if err := ledger.VerifyAuditProof(b); err != nil {
						errCh <- fmt.Errorf("reader %d offline verify proof: %w", rid, err)
						return
					}
				}
			}
		}(r)
	}
	wg.Wait()
	stopWriters.Store(true)
	close(errCh)
	for err := range errCh {
		t.Fatalf("[%s] concurrent snapshot error: %v", name, err)
	}
}

func TestPointInTimeTrialBalanceAndMerkleProofs(t *testing.T) {
	ctx := context.Background()

	// 1. SQLite WAL
	sqPath := filepath.Join(t.TempDir(), "pit.db")
	sq, err := sqlite.Open(ctx, sqPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer sq.Close()
	runPointInTimeAndProofSuite(t, "sqlite", sq, "t_pit_sq")

	// 2. testpgsim
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("pgSim.Migrate: %v", err)
	}
	runPointInTimeAndProofSuite(t, "testpgsim", pgSim, "t_pit_sim")

	// 3. HTTP endpoints GET /v1/audit/trial-balance and GET /v1/audit/proof
	ts := httptest.NewServer(httpapi.NewHandler(sq))
	defer ts.Close()

	// Conflicting query params -> 400
	resp, err := http.Get(ts.URL + "/v1/audit/trial-balance?tenant_id=t_pit_sq&as_of_seq=3&as_of_committed_at=" + url.QueryEscape(time.Now().UTC().Format(time.RFC3339)))
	if err != nil {
		t.Fatalf("http conflicting tb: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on conflicting trial-balance selectors, got %d", resp.StatusCode)
	}

	// Out-of-range as_of_seq=999 -> 404
	resp, err = http.Get(ts.URL + "/v1/audit/trial-balance?tenant_id=t_pit_sq&as_of_seq=999")
	if err != nil {
		t.Fatalf("http seq 999 tb: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on as_of_seq=999, got %d", resp.StatusCode)
	}

	// Valid GET /v1/audit/trial-balance?tenant_id=t_pit_sq&as_of_seq=3 -> 200
	resp, err = http.Get(ts.URL + "/v1/audit/trial-balance?tenant_id=t_pit_sq&as_of_seq=3")
	if err != nil {
		t.Fatalf("http valid tb: %v", err)
	}
	var httpSnap ledger.TrialBalanceSnapshot
	_ = json.NewDecoder(resp.Body).Decode(&httpSnap)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || httpSnap.CutSeq != 3 {
		t.Fatalf("expected 200 cut_seq=3, got status=%d snap=%+v", resp.StatusCode, httpSnap)
	}

	// Valid GET /v1/audit/proof?tenant_id=t_pit_sq&seq=4&up_to_seq=8&anchor_seq=5 -> 200 and verifies offline!
	resp, err = http.Get(ts.URL + "/v1/audit/proof?tenant_id=t_pit_sq&seq=4&up_to_seq=8&anchor_seq=5")
	if err != nil {
		t.Fatalf("http valid proof: %v", err)
	}
	var httpBundle ledger.AuditProofBundle
	_ = json.NewDecoder(resp.Body).Decode(&httpBundle)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /v1/audit/proof, got %d", resp.StatusCode)
	}
	if err := ledger.VerifyAuditProof(httpBundle); err != nil {
		t.Fatalf("HTTP exported proof failed offline VerifyAuditProof: %v", err)
	}

	// Out-of-range seq on /v1/audit/proof -> 404
	resp, err = http.Get(ts.URL + "/v1/audit/proof?tenant_id=t_pit_sq&seq=99999")
	if err != nil {
		t.Fatalf("http proof 404: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on out-of-range /v1/audit/proof, got %d", resp.StatusCode)
	}

	// 4. Live PostgreSQL when DATABASE_URL is configured.
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_pit_live_%d", time.Now().UnixNano())
		runPointInTimeAndProofSuite(t, "live-postgres", live, tenant)
	}
}
