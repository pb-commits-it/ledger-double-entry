package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
)

func runChaosCommand(args []string) int {
	fs := flag.NewFlagSet("chaos-bench", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "Storage engine: sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite file path or PostgreSQL DSN (defaults to DATABASE_URL for postgres)")
	tenant := fs.String("tenant", "", "Optional tenant ID")
	txns := fs.Int("txns", 100_000, "Total concurrent operations")
	workers := fs.Int("workers", 32, "Concurrent HTTP worker goroutines")
	sigkills := fs.Int("sigkill-cycles", 15, "Number of real SIGKILL daemon crash/recovery cycles")
	wallets := fs.Int("wallets", 64, "Number of guarded customer wallet accounts")
	codeGitSHA := fs.String("code-git-sha", "", "Optional git commit SHA override for benchmark provenance")
	v02Mix := fs.Bool("v02-mix", false, "Enable v0.2 multi-currency FX, atomic batches, outbox, and anchored Merkle proof verification")
	jsonOut := fs.String("json-out", "", "Optional path to write full JSON benchmark artifact")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *dsn == "" && (*driver == "postgres" || *driver == "pgx") {
		*dsn = os.Getenv("DATABASE_URL")
	}

	rep, err := chaos.Run(context.Background(), chaos.Config{
		Driver:        *driver,
		DSN:           *dsn,
		TenantID:      *tenant,
		Txns:          *txns,
		Workers:       *workers,
		SigkillCycles: *sigkills,
		Wallets:       *wallets,
		CodeGitSHA:    *codeGitSHA,
		EnableV02Mix:  *v02Mix,
	})
	pretty, mErr := json.MarshalIndent(rep, "", "  ")
	if mErr == nil {
		fmt.Fprintln(os.Stdout, string(pretty))
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos-bench failed: %v\n", err)
		return 1
	}
	if rErr := chaos.ValidateReportReconciliation(rep); rErr != nil {
		fmt.Fprintf(os.Stderr, "chaos-bench reconciliation failed: %v\n", rErr)
		return 1
	}
	if *jsonOut != "" {
		if pErr := chaos.ValidateCommittedProvenance(rep); pErr != nil {
			fmt.Fprintf(os.Stderr, "chaos-bench provenance failed (refusing to write --json-out): %v\n", pErr)
			return 1
		}
		if mErr != nil {
			fmt.Fprintf(os.Stderr, "chaos-bench marshal json-out: %v\n", mErr)
			return 1
		}
		if wErr := os.WriteFile(*jsonOut, append(pretty, '\n'), 0o644); wErr != nil {
			fmt.Fprintf(os.Stderr, "chaos-bench write json-out: %v\n", wErr)
			return 1
		}
	}
	return 0
}
