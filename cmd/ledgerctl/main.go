package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

const apiVersion = "1.1.0"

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

func runVerifyChain(args []string) int {
	fs := flag.NewFlagSet("verify-chain", flag.ContinueOnError)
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
		fmt.Fprintf(os.Stderr, "verify-chain open error: %v\n", err)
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
	_ = json.NewEncoder(os.Stdout).Encode(receipt)
	if vErr != nil {
		fmt.Fprintf(os.Stderr, "verify-chain failed: %v\n", vErr)
		return 1
	}
	return 0
}

func printTrialBalanceTable(snap ledger.TrialBalanceSnapshot) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "TENANT\t%s\tMODE\t%s\tCUT_SEQ\t%d\tENTRIES\t%d\n",
		snap.TenantID, snap.Mode, snap.CutSeq, snap.EntriesIncluded)
	fmt.Fprintln(tw, "ACCOUNT\tCURRENCY\tNORMAL_SIDE\tPOSTED_DEBITS\tPOSTED_CREDITS\tPOSTED_NORMAL")
	for _, a := range snap.Accounts {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\n",
			a.AccountID, a.Currency, a.NormalSide.String(), a.PostedDebits, a.PostedCredits, a.PostedNormal)
	}
	fmt.Fprintln(tw, "CURRENCY\tTOTAL_DEBITS\tTOTAL_CREDITS")
	for _, tb := range snap.TrialBalances {
		fmt.Fprintf(tw, "%s\t%d\t%d\n", tb.Currency, tb.PostedDebits, tb.PostedCredits)
	}
	_ = tw.Flush()
}

func runTrialBalance(args []string) int {
	fs := flag.NewFlagSet("trial-balance", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "default", "Tenant ID")
	expectSeq := fs.Uint64("expect-seq", 0, "Optional external anchor: expected head_seq (head mode)")
	expectHash := fs.String("expect-hash", "", "Optional external anchor: expected 64-hex head_hash (head mode)")
	asOfSeq := fs.String("as-of-seq", "", "Optional point-in-time journal sequence number")
	asOfCommitted := fs.String("as-of-committed", "", "Optional point-in-time RFC3339 committed timestamp")
	asOfEffective := fs.String("as-of-effective", "", "Optional point-in-time RFC3339 effective timestamp")
	format := fs.String("format", "json", "Output format: json | table")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	fmtMode := strings.ToLower(strings.TrimSpace(*format))
	if fmtMode != "json" && fmtMode != "table" {
		fmt.Fprintf(os.Stderr, "trial-balance: invalid --format %q (expected json or table)\n", *format)
		return 2
	}

	hasSelector := strings.TrimSpace(*asOfSeq) != "" ||
		strings.TrimSpace(*asOfCommitted) != "" ||
		strings.TrimSpace(*asOfEffective) != ""

	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "trial-balance open error: %v\n", err)
		return 1
	}
	defer closeFn()

	if hasSelector || fmtMode == "table" {
		pitEng, ok := eng.(ledger.PointInTimeAuditEngine)
		if !ok {
			fmt.Fprintf(os.Stderr, "trial-balance: engine does not support point-in-time queries\n")
			return 1
		}
		q := ledger.TrialBalanceQuery{TenantID: *tenant}
		if raw := strings.TrimSpace(*asOfSeq); raw != "" {
			v, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				fmt.Fprintf(os.Stderr, "trial-balance: invalid --as-of-seq %q\n", raw)
				return 2
			}
			q.AsOfSeq = &v
		}
		if raw := strings.TrimSpace(*asOfCommitted); raw != "" {
			ts, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				fmt.Fprintf(os.Stderr, "trial-balance: invalid --as-of-committed %q\n", raw)
				return 2
			}
			q.AsOfCommittedAt = &ts
		}
		if raw := strings.TrimSpace(*asOfEffective); raw != "" {
			ts, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				fmt.Fprintf(os.Stderr, "trial-balance: invalid --as-of-effective %q\n", raw)
				return 2
			}
			q.AsOfEffectiveAt = &ts
		}
		snap, err := pitEng.GetTrialBalanceAt(ctx, q)
		if err != nil {
			fmt.Fprintf(os.Stderr, "trial-balance error: %v\n", err)
			return 1
		}
		if fmtMode == "table" {
			printTrialBalanceTable(snap)
		} else {
			_ = json.NewEncoder(os.Stdout).Encode(snap)
		}
		return 0
	}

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
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"tenant_id":       receipt.TenantID,
		"verified":        receipt.Verified,
		"head_seq":        receipt.HeadSeq,
		"merkle_root":     receipt.MerkleRoot,
		"trial_balances":  receipt.TrialBalances,
		"entries_checked": receipt.EntriesChecked,
	})
	if vErr != nil {
		fmt.Fprintf(os.Stderr, "trial-balance failed: %v\n", vErr)
		return 1
	}
	return 0
}

func runVersion(args []string) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]string{
		"version":     httpapi.ServerVersion,
		"api_version": apiVersion,
		"go_version":  runtime.Version(),
	})
	return 0
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ledgerctl <migrate|verify-chain|trial-balance|export-proof|verify-proof|outbox|scheduled|chaos-bench|version> [flags]")
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	switch sub {
	case "migrate":
		os.Exit(runMigrate(args))
	case "verify-chain":
		os.Exit(runVerifyChain(args))
	case "trial-balance":
		os.Exit(runTrialBalance(args))
	case "export-proof":
		os.Exit(runExportProof(args))
	case "verify-proof":
		os.Exit(runVerifyProof(args))
	case "outbox":
		os.Exit(runOutboxCommand(args))
	case "scheduled":
		os.Exit(runScheduledCommand(args))
	case "chaos-bench":
		os.Exit(runChaosCommand(args))
	case "version":
		os.Exit(runVersion(args))
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		os.Exit(2)
	}
}
