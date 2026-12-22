package tests

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
)

func TestChaosSIGKILLSubprocess(t *testing.T) {
	txns := 6_000
	kills := 5
	if raw := strings.TrimSpace(os.Getenv("LEDGER_CHAOS_TEST_TXNS")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			txns = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("LEDGER_CHAOS_TEST_KILLS")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 0 {
			kills = parsed
		}
	}

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "chaos_sigkill.db")

	rep, err := chaos.Run(ctx, chaos.Config{
		Driver:        "sqlite",
		DSN:           dbPath,
		TenantID:      "t_chaos",
		Txns:          txns,
		Workers:       32,
		SigkillCycles: kills,
		Wallets:       48,
	})
	if err != nil {
		t.Fatalf("chaos.Run failed: %v", err)
	}
	if !rep.Verified {
		t.Fatalf("expected Verified=true, got %+v", rep)
	}
	if rep.SigkillCycles != kills {
		t.Fatalf("expected %d SIGKILL cycles, observed %d", kills, rep.SigkillCycles)
	}
	if rep.OverdraftsLeaked != 0 {
		t.Fatalf("expected 0 overdrafts leaked, got %d", rep.OverdraftsLeaked)
	}
	if rep.DuplicatePostings != 0 {
		t.Fatalf("expected 0 duplicate postings, got %d", rep.DuplicatePostings)
	}
	if rep.BrokenHashes != 0 {
		t.Fatalf("expected 0 broken hashes, got %d", rep.BrokenHashes)
	}
	if rep.LeakedPendingMinor != 0 {
		t.Fatalf("expected 0 leaked pending minor units, got %d", rep.LeakedPendingMinor)
	}
	if rep.ConservationDriftMinor != 0 {
		t.Fatalf("expected 0-cent conservation drift, got %d", rep.ConservationDriftMinor)
	}

	// Execute independent CLI auditor `ledgerctl verify-chain` against the post-SIGKILL WAL DB.
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmd := exec.Command(goBin, "run", "../cmd/ledgerctl", "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_chaos")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("ledgerctl verify-chain failed after SIGKILL suite: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), `"verified":true`) && !strings.Contains(out.String(), `"verified": true`) {
		t.Fatalf("unexpected verify-chain output: %s", out.String())
	}
}
