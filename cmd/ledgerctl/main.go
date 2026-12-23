package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func openCLIEngine(ctx context.Context, driver, dsn string) (ledger.Engine, func(), error) {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "sqlite":
		if dsn == "" {
			dsn = "ledger.db"
		}
		s, err := sqlite.Open(ctx, dsn)
		if err != nil {
			return nil, nil, err
		}
		return s, func() { _ = s.Close() }, nil
	case "postgres", "pgx":
		if dsn == "" {
			dsn = os.Getenv("DATABASE_URL")
		}
		if dsn == "" {
			return nil, nil, fmt.Errorf("postgres driver requires --dsn or DATABASE_URL")
		}
		s, err := postgres.Open(ctx, dsn)
		if err != nil {
			return nil, nil, err
		}
		return s, s.Close, nil
	default:
		return nil, nil, fmt.Errorf("unsupported --driver %q (expected sqlite or postgres)", driver)
	}
}

func runMigrate(args []string) int {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ctx := context.Background()
	_, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "migrate error: %v\n", err)
		return 1
	}
	closeFn()
	fmt.Fprintf(os.Stdout, `{"status":"migrated","driver":%q}`+"\n", *driver)
	return 0
}

func runVerifyOrTrial(sub string, args []string) int {
	fs := flag.NewFlagSet(sub, flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "default", "Tenant ID to verify")
	expectSeq := fs.Uint64("expect-seq", 0, "Optional external anchor: expected head_seq")
	expectHash := fs.String("expect-hash", "", "Optional external anchor: expected 64-hex head_hash")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s open error: %v\n", sub, err)
		return 1
	}
	defer closeFn()

	receipt, vErr := eng.VerifyIntegrity(ctx, *tenant)
	if vErr == nil && (*expectSeq > 0 && receipt.HeadSeq != *expectSeq) {
		receipt.Verified = false
		receipt.ViolationReason = fmt.Sprintf("external anchor seq mismatch: got %d, expected %d", receipt.HeadSeq, *expectSeq)
		vErr = ledger.ErrIntegrityViolation
	}
	if vErr == nil && (*expectHash != "" && !strings.EqualFold(receipt.HeadHash, strings.TrimSpace(*expectHash))) {
		receipt.Verified = false
		receipt.ViolationReason = fmt.Sprintf("external anchor hash mismatch: got %s, expected %s", receipt.HeadHash, *expectHash)
		vErr = ledger.ErrIntegrityViolation
	}
	enc := json.NewEncoder(os.Stdout)
	if sub == "trial-balance" {
		_ = enc.Encode(map[string]any{
			"tenant_id":       receipt.TenantID,
			"verified":        receipt.Verified,
			"head_seq":        receipt.HeadSeq,
			"trial_balances":  receipt.TrialBalances,
			"entries_checked": receipt.EntriesChecked,
		})
	} else {
		_ = enc.Encode(receipt)
	}
	if vErr != nil {
		fmt.Fprintf(os.Stderr, "%s failed: %v\n", sub, vErr)
		return 1
	}
	return 0
}

func runChaosBenchStub(args []string) int {
	return runChaosCommand(args)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ledgerctl <migrate|verify-chain|trial-balance|chaos-bench> [flags]")
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	switch sub {
	case "migrate":
		os.Exit(runMigrate(args))
	case "verify-chain", "trial-balance":
		os.Exit(runVerifyOrTrial(sub, args))
	case "chaos-bench":
		os.Exit(runChaosBenchStub(args))
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		os.Exit(2)
	}
}
