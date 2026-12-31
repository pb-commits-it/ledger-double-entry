package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func runScheduledCommand(args []string) int {
	if len(args) < 1 || args[0] != "materialize" {
		fmt.Fprintln(os.Stderr, "usage: ledgerctl scheduled materialize [flags]")
		return 2
	}
	fs := flag.NewFlagSet("scheduled materialize", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "", "Optional tenant ID filter (empty sweeps all tenants)")
	limit := fs.Int("limit", 1000, "Max due scheduled entries to process")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}

	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scheduled materialize open error: %v\n", err)
		return 1
	}
	defer closeFn()

	schedEng, ok := eng.(ledger.ScheduleEngine)
	if !ok {
		fmt.Fprintln(os.Stderr, "scheduled materialize: storage engine does not support scheduled entries")
		return 1
	}

	res, err := schedEng.MaterializeScheduledEntries(ctx, *tenant, time.Now().UTC(), *limit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scheduled materialize error: %v\n", err)
		return 1
	}
	_ = json.NewEncoder(os.Stdout).Encode(res)
	return 0
}
