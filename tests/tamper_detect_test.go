package tests

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/internal/testpgsim"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatalf("open %s: %v", src, err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatalf("create %s: %v", dst, err)
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
}

func seedFourEntries(t *testing.T, eng ledger.Engine, tenant string) {
	t.Helper()
	ctx := context.Background()
	for _, req := range []ledger.CreateAccountReq{
		{TenantID: tenant, AccountID: "acct_treasury", Name: "Treasury", Currency: "USD", NormalSide: ledger.DebitNormal, EnforceNonNegative: false},
		{TenantID: tenant, AccountID: "acct_alice", Name: "Alice", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
		{TenantID: tenant, AccountID: "acct_bob", Name: "Bob", Currency: "USD", NormalSide: ledger.CreditNormal, EnforceNonNegative: true},
	} {
		if _, err := eng.CreateAccount(ctx, req); err != nil {
			t.Fatalf("CreateAccount(%s): %v", req.AccountID, err)
		}
	}

	// seq 1: fund Alice $100.00
	e1, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "t-seq-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: 10_000},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 10_000},
		},
	})
	if err != nil {
		t.Fatalf("seq 1: %v", err)
	}
	const zeroHex64 = "0000000000000000000000000000000000000000000000000000000000000000"
	if e1.EntryHash == "" || e1.EntryHash == zeroHex64 {
		t.Fatalf("expected non-zero cryptographic EntryHash on seq 1, got %q", e1.EntryHash)
	}

	// seq 2..4: three transfers Alice -> Bob ($10, $15, $20)
	for seq := 2; seq <= 4; seq++ {
		amt := int64(seq * 500)
		if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
			TenantID:       tenant,
			IdempotencyKey: fmt.Sprintf("t-seq-%d", seq),
			Currency:       "USD",
			Legs: []ledger.Leg{
				{AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: amt},
				{AccountID: "acct_bob", Direction: ledger.Credit, AmountMinor: amt},
			},
		}); err != nil {
			t.Fatalf("seq %d: %v", seq, err)
		}
	}
}

func TestTamperDetectionPinpointsExactSeqSQLite(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	origPath := filepath.Join(dir, "orig.db")

	origStore, err := sqlite.Open(ctx, origPath)
	if err != nil {
		t.Fatalf("sqlite.Open orig: %v", err)
	}
	seedFourEntries(t, origStore, "t_audit")

	receipt, err := origStore.VerifyIntegrity(ctx, "t_audit")
	if err != nil || !receipt.Verified || receipt.EntriesChecked != 4 || receipt.HeadSeq != 4 {
		t.Fatalf("expected clean receipt (4 entries), got %+v, err=%v", receipt, err)
	}
	// Checkpoint WAL into main database file before making forensic copies.
	if _, err := origStore.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	_ = origStore.Close()

	// Copy 1: Bypass triggers and alter 1 cent on seq = 3.
	centCopy := filepath.Join(dir, "tamper_cent.db")
	copyFile(t, origPath, centCopy)
	rawDB1, err := sql.Open("sqlite", centCopy)
	if err != nil {
		t.Fatalf("open rawDB1: %v", err)
	}
	if _, err := rawDB1.ExecContext(ctx, `
		DROP TRIGGER trg_ledger_postings_no_update;
		UPDATE ledger_postings SET amount_minor = amount_minor + 1
		WHERE tenant_id = 't_audit' AND entry_seq = 3 AND leg_index = 0;
	`); err != nil {
		t.Fatalf("tamper 1 cent: %v", err)
	}
	_ = rawDB1.Close()

	s1, err := sqlite.Open(ctx, centCopy)
	if err != nil {
		t.Fatalf("reopen s1: %v", err)
	}
	defer s1.Close()
	r1, err := s1.VerifyIntegrity(ctx, "t_audit")
	if !errors.Is(err, ledger.ErrIntegrityViolation) || r1.Verified || r1.CorruptedSeq != 3 {
		t.Fatalf("expected ErrIntegrityViolation at seq=3, got receipt=%+v err=%v", r1, err)
	}

	// Copy 2: Bypass triggers and drop middle row seq = 2.
	dropMidCopy := filepath.Join(dir, "tamper_drop_mid.db")
	copyFile(t, origPath, dropMidCopy)
	rawDB2, err := sql.Open("sqlite", dropMidCopy)
	if err != nil {
		t.Fatalf("open rawDB2: %v", err)
	}
	if _, err := rawDB2.ExecContext(ctx, `
		PRAGMA foreign_keys = OFF;
		DROP TRIGGER trg_ledger_postings_no_delete;
		DROP TRIGGER trg_journal_entries_no_delete;
		DELETE FROM ledger_postings WHERE tenant_id = 't_audit' AND entry_seq = 2;
		DELETE FROM journal_entries WHERE tenant_id = 't_audit' AND seq = 2;
	`); err != nil {
		t.Fatalf("tamper drop seq 2: %v", err)
	}
	_ = rawDB2.Close()

	s2, err := sqlite.Open(ctx, dropMidCopy)
	if err != nil {
		t.Fatalf("reopen s2: %v", err)
	}
	defer s2.Close()
	r2, err := s2.VerifyIntegrity(ctx, "t_audit")
	if !errors.Is(err, ledger.ErrIntegrityViolation) || r2.Verified || r2.CorruptedSeq != 2 {
		t.Fatalf("expected ErrIntegrityViolation at seq=2, got receipt=%+v err=%v", r2, err)
	}

	// Copy 3: Bypass triggers and drop tail row seq = 4.
	dropTailCopy := filepath.Join(dir, "tamper_drop_tail.db")
	copyFile(t, origPath, dropTailCopy)
	rawDB3, err := sql.Open("sqlite", dropTailCopy)
	if err != nil {
		t.Fatalf("open rawDB3: %v", err)
	}
	if _, err := rawDB3.ExecContext(ctx, `
		PRAGMA foreign_keys = OFF;
		DROP TRIGGER trg_ledger_postings_no_delete;
		DROP TRIGGER trg_journal_entries_no_delete;
		DELETE FROM ledger_postings WHERE tenant_id = 't_audit' AND entry_seq = 4;
		DELETE FROM journal_entries WHERE tenant_id = 't_audit' AND seq = 4;
	`); err != nil {
		t.Fatalf("tamper drop tail seq 4: %v", err)
	}
	_ = rawDB3.Close()

	s3, err := sqlite.Open(ctx, dropTailCopy)
	if err != nil {
		t.Fatalf("reopen s3: %v", err)
	}
	defer s3.Close()
	r3, err := s3.VerifyIntegrity(ctx, "t_audit")
	if !errors.Is(err, ledger.ErrIntegrityViolation) || r3.Verified || r3.CorruptedSeq != 4 {
		t.Fatalf("expected ErrIntegrityViolation at tail seq=4, got receipt=%+v err=%v", r3, err)
	}
}

func TestTamperDetectionPinpointsExactSeqPostgres(t *testing.T) {
	ctx := context.Background()
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	pg := postgres.NewWithPool(sim)
	if err := pg.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	seedFourEntries(t, pg, "t_pg_audit")

	okRec, err := pg.VerifyIntegrity(ctx, "t_pg_audit")
	if err != nil || !okRec.Verified || okRec.HeadSeq != 4 {
		t.Fatalf("expected clean pg VerifyIntegrity, got %+v, err=%v", okRec, err)
	}

	// Temporarily bypass triggers to alter 1 cent on seq = 3.
	sim.SetTriggersEnabled(false)
	if _, err := sim.Exec(ctx,
		`UPDATE ledger_postings SET amount_minor = $1 WHERE tenant_id = $2 AND entry_seq = $3 AND leg_index = $4`,
		int64(1501), "t_pg_audit", int64(3), 0,
	); err != nil {
		t.Fatalf("pg tamper 1 cent: %v", err)
	}
	sim.SetTriggersEnabled(true)

	badRec, err := pg.VerifyIntegrity(ctx, "t_pg_audit")
	if !errors.Is(err, ledger.ErrIntegrityViolation) || badRec.Verified || badRec.CorruptedSeq != 3 {
		t.Fatalf("expected pg ErrIntegrityViolation at seq=3, got %+v, err=%v", badRec, err)
	}
}
