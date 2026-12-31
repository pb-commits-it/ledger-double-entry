package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func runOutboxCommand(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: ledgerctl outbox <read|ack> [flags]")
		return 2
	}
	switch args[0] {
	case "read":
		return runOutboxRead(args[1:])
	case "ack":
		return runOutboxAck(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "unknown outbox subcommand %q (expected read or ack)\n", args[0])
		return 2
	}
}

func runOutboxRead(args []string) int {
	fs := flag.NewFlagSet("outbox read", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "default", "Tenant ID")
	consumer := fs.String("consumer", "", "Optional consumer ID to resume from last_acked_seq")
	afterSeq := fs.Uint64("after-seq", 0, "Optional explicit after_seq")
	eventType := fs.String("event-type", "", "Optional comma-separated event_type filter")
	limit := fs.Int("limit", ledger.DefaultOutboxReadLimit, "Max events per page")
	format := fs.String("format", "json", "Output format: json | table")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	fmtMode := strings.ToLower(strings.TrimSpace(*format))
	if fmtMode != "json" && fmtMode != "table" {
		fmt.Fprintf(os.Stderr, "outbox read: invalid --format %q (expected json or table)\n", *format)
		return 2
	}

	var types []string
	if strings.TrimSpace(*eventType) != "" {
		for _, p := range strings.Split(*eventType, ",") {
			if t := strings.TrimSpace(p); t != "" {
				types = append(types, t)
			}
		}
	}

	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "outbox read open error: %v\n", err)
		return 1
	}
	defer closeFn()

	obEng, ok := eng.(ledger.OutboxEngine)
	if !ok {
		fmt.Fprintln(os.Stderr, "outbox read: storage engine does not support outbox")
		return 1
	}

	page, err := obEng.ReadOutbox(ctx, ledger.OutboxReadRequest{
		TenantID:   *tenant,
		AfterSeq:   *afterSeq,
		ConsumerID: *consumer,
		EventTypes: types,
		Limit:      *limit,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "outbox read error: %v\n", err)
		return 1
	}

	if fmtMode == "table" {
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "EVENT_SEQ\tEVENT_ID\tEVENT_TYPE\tRESOURCE_ID\tJOURNAL_SEQ\tCOMMITTED_AT")
		for _, ev := range page.Events {
			fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%d\t%s\n",
				ev.EventSeq, ev.EventID, ev.EventType, ev.ResourceID, ev.JournalSeq, ev.CommittedAt.Format(time.RFC3339Nano))
		}
		_ = tw.Flush()
		return 0
	}

	_ = json.NewEncoder(os.Stdout).Encode(page)
	return 0
}

func runOutboxAck(args []string) int {
	fs := flag.NewFlagSet("outbox ack", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "default", "Tenant ID")
	consumer := fs.String("consumer", "", "Consumer ID (required)")
	ackSeq := fs.Uint64("ack-seq", 0, "Monotonic outbox event_seq to acknowledge")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*consumer) == "" {
		fmt.Fprintln(os.Stderr, "outbox ack: --consumer is required")
		return 2
	}

	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "outbox ack open error: %v\n", err)
		return 1
	}
	defer closeFn()

	obEng, ok := eng.(ledger.OutboxEngine)
	if !ok {
		fmt.Fprintln(os.Stderr, "outbox ack: storage engine does not support outbox")
		return 1
	}

	cp, err := obEng.AckOutbox(ctx, *tenant, *consumer, *ackSeq)
	if err != nil {
		fmt.Fprintf(os.Stderr, "outbox ack error: %v\n", err)
		return 1
	}
	_ = json.NewEncoder(os.Stdout).Encode(cp)
	return 0
}
