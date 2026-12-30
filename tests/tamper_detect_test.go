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
	"time"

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
	e1, err := eng.PostTransfer(ctx, ledger.PostCommand{
		TenantID: tenant, IdempotencyKey: "t-seq-1", Currency: "USD",
		Legs: []ledger.Leg{
			{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: 10_000},
			{AccountID: "acct_alice", Direction: ledger.Credit, AmountMinor: 10_000},
		},
		MetadataJSON: []byte(`{"memo":"seed"}`),
	})
	if err != nil {
		t.Fatalf("seq 1: %v", err)
	}
	const zeroHex64 = "0000000000000000000000000000000000000000000000000000000000000000"
	if e1.EntryHash == "" || e1.EntryHash == zeroHex64 {
		t.Fatalf("expected non-zero EntryHash on seq 1, got %q", e1.EntryHash)
	}
	for seq := 2; seq <= 4; seq++ {
		amt := int64(seq * 500)
		if _, err := eng.PostTransfer(ctx, ledger.PostCommand{
			TenantID: tenant, IdempotencyKey: fmt.Sprintf("t-seq-%d", seq), Currency: "USD",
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
	if _, err := origStore.DB().ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	_ = origStore.Close()

	cases := []struct {
		name    string
		sqlStmt string
		wantSeq uint64
	}{
		{
			name: "alter_1_cent_seq_3",
			sqlStmt: `DROP TRIGGER trg_ledger_postings_no_update;
			          UPDATE ledger_postings SET amount_minor = amount_minor + 1 WHERE tenant_id = 't_audit' AND entry_seq = 3 AND leg_index = 0;`,
			wantSeq: 3,
		},
		{
			name: "alter_metadata_seq_1",
			sqlStmt: `DROP TRIGGER trg_journal_entries_no_update;
			          UPDATE journal_entries SET metadata_json = '{"memo":"forged"}' WHERE tenant_id = 't_audit' AND seq = 1;`,
			wantSeq: 1,
		},
		{
			name: "drop_mid_seq_2",
			sqlStmt: `PRAGMA foreign_keys = OFF;
			          DROP TRIGGER trg_ledger_postings_no_delete; DROP TRIGGER trg_journal_entries_no_delete;
			          DELETE FROM ledger_postings WHERE tenant_id = 't_audit' AND entry_seq = 2;
			          DELETE FROM journal_entries WHERE tenant_id = 't_audit' AND seq = 2;`,
			wantSeq: 2,
		},
		{
			name: "drop_tail_seq_4",
			sqlStmt: `PRAGMA foreign_keys = OFF;
			          DROP TRIGGER trg_ledger_postings_no_delete; DROP TRIGGER trg_journal_entries_no_delete;
			          DELETE FROM ledger_postings WHERE tenant_id = 't_audit' AND entry_seq = 4;
			          DELETE FROM journal_entries WHERE tenant_id = 't_audit' AND seq = 4;`,
			wantSeq: 4,
		},
	}

	for _, tc := range cases {
		dbCopy := filepath.Join(dir, tc.name+".db")
		copyFile(t, origPath, dbCopy)
		rawDB, err := sql.Open("sqlite", dbCopy)
		if err != nil {
			t.Fatalf("[%s] open raw: %v", tc.name, err)
		}
		if _, err := rawDB.ExecContext(ctx, tc.sqlStmt); err != nil {
			t.Fatalf("[%s] tamper exec: %v", tc.name, err)
		}
		_ = rawDB.Close()

		st, err := sqlite.Open(ctx, dbCopy)
		if err != nil {
			t.Fatalf("[%s] reopen: %v", tc.name, err)
		}
		rec, vErr := st.VerifyIntegrity(ctx, "t_audit")
		_ = st.Close()
		if !errors.Is(vErr, ledger.ErrIntegrityViolation) || rec.Verified || rec.CorruptedSeq != tc.wantSeq {
			t.Fatalf("[%s] expected CorruptedSeq=%d, got rec=%+v err=%v", tc.name, tc.wantSeq, rec, vErr)
		}
	}
}

func TestTamperDetectionPinpointsExactSeqPostgres(t *testing.T) {
	ctx := context.Background()

	// 1. Simulator verification (enforcing single-open-resultset conn busy check).
	sim := testpgsim.NewPool(testpgsim.Options{EnforceByteLockOrder: true})
	defer sim.Close()
	pgSim := postgres.NewWithPool(sim)
	if err := pgSim.Migrate(ctx); err != nil {
		t.Fatalf("Migrate sim: %v", err)
	}
	seedFourEntries(t, pgSim, "t_pg_audit")
	if okRec, err := pgSim.VerifyIntegrity(ctx, "t_pg_audit"); err != nil || !okRec.Verified || okRec.HeadSeq != 4 {
		t.Fatalf("expected clean sim VerifyIntegrity, got %+v, err=%v", okRec, err)
	}
	sim.SetTriggersEnabled(false)
	if _, err := sim.Exec(ctx, `UPDATE ledger_postings SET amount_minor = $1 WHERE tenant_id = $2 AND entry_seq = $3 AND leg_index = $4`, int64(1501), "t_pg_audit", int64(3), 0); err != nil {
		t.Fatalf("sim tamper: %v", err)
	}
	sim.SetTriggersEnabled(true)
	if badRec, err := pgSim.VerifyIntegrity(ctx, "t_pg_audit"); !errors.Is(err, ledger.ErrIntegrityViolation) || badRec.CorruptedSeq != 3 {
		t.Fatalf("expected sim CorruptedSeq=3, got %+v err=%v", badRec, err)
	}

	// 2. Live PostgreSQL verification when DATABASE_URL is configured (single-stream verify, NULL LEFT JOIN legs, TRUNCATE guard).
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		live, err := postgres.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("postgres.Open live: %v", err)
		}
		defer live.Close()
		tenant := fmt.Sprintf("t_live_tamper_%d", time.Now().UnixNano())
		seedFourEntries(t, live, tenant)

		// Include a voided hold so VerifyIntegrity exercises NULL LEFT JOIN legs on real Postgres.
		h, err := live.PlaceHold(ctx, ledger.HoldCommand{
			TenantID: tenant, HoldID: "h_v1", IdempotencyKey: "idem_hv1",
			DebitAccountID: "acct_alice", CreditAccountID: "acct_bob", Currency: "USD",
			AmountMinor: 200, ExpiresAt: time.Now().UTC().Add(10 * time.Minute),
		})
		if err != nil {
			t.Fatalf("live PlaceHold: %v", err)
		}
		if _, err := live.VoidHold(ctx, tenant, h.HoldID, "idem_void_hv1"); err != nil {
			t.Fatalf("live VoidHold: %v", err)
		}

		okLive, err := live.VerifyIntegrity(ctx, tenant)
		if err != nil || !okLive.Verified || okLive.HeadSeq != 5 {
			t.Fatalf("expected clean live PG VerifyIntegrity (head_seq=5), got %+v err=%v", okLive, err)
		}

		// Verify BEFORE TRUNCATE statement trigger blocks table truncation.
		if _, err := live.Pool().Exec(ctx, `TRUNCATE ledger_postings, journal_entries`); err == nil {
			t.Fatalf("expected BEFORE TRUNCATE trigger to reject TRUNCATE")
		}
	}
}
