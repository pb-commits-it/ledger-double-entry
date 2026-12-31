package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/postgres"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func openEngine(ctx context.Context, driver, dsn string) (ledger.Engine, func(), error) {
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
		return nil, nil, fmt.Errorf("unsupported driver %q (expected sqlite or postgres)", driver)
	}
}

func writeReadyFileAtomic(path, addr string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(addr+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func main() {
	var (
		driver           = flag.String("driver", "sqlite", "Storage engine: sqlite | postgres")
		dsn              = flag.String("dsn", "", "SQLite file path or PostgreSQL DSN (defaults to DATABASE_URL for postgres)")
		addr             = flag.String("addr", "127.0.0.1:8080", "Listen TCP address (loopback required by default)")
		allowNonLoopback = flag.Bool("allow-non-loopback", false, "Explicitly permit binding non-loopback network interfaces")
		readyFile        = flag.String("ready-file", "", "Optional file path written atomically once TCP listener is bound")
		logFormat        = flag.String("log-format", "text", "Log format: text | json")
	)
	flag.Parse()

	lf := strings.ToLower(strings.TrimSpace(*logFormat))
	if lf != "text" && lf != "json" {
		fmt.Fprintf(os.Stderr, "ledgerd: invalid --log-format %q (expected text or json)\n", *logFormat)
		os.Exit(2)
	}
	var logger *slog.Logger
	if lf == "json" {
		logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}

	logErr := func(msg string, err error) {
		if logger != nil {
			logger.Error(msg, "error", err.Error())
		} else {
			fmt.Fprintf(os.Stderr, "ledgerd: %s: %v\n", msg, err)
		}
	}

	if err := httpapi.ValidateListenAddr(*addr, *allowNonLoopback); err != nil {
		logErr("invalid listen address", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	eng, closeFn, err := openEngine(ctx, *driver, *dsn)
	if err != nil {
		logErr("init store", err)
		os.Exit(1)
	}
	defer closeFn()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		logErr("listen "+*addr, err)
		os.Exit(1)
	}

	actualAddr := ln.Addr().String()
	if *readyFile != "" {
		if err := writeReadyFileAtomic(*readyFile, actualAddr); err != nil {
			logErr("write ready-file", err)
			os.Exit(1)
		}
	}
	if logger != nil {
		logger.Info("ledgerd listening", "addr", "http://"+actualAddr, "driver", *driver, "version", httpapi.ServerVersion)
	} else {
		fmt.Fprintf(os.Stdout, "ledgerd listening on http://%s (driver=%s)\n", actualAddr, *driver)
	}

	srv := httpapi.NewHTTPServer(actualAddr, httpapi.NewHandlerWithOptions(eng, httpapi.Options{
		AllowNonLoopback: *allowNonLoopback,
	}))
	errCh := make(chan error, 1)
	go func() {
		if sErr := srv.Serve(ln); sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
			errCh <- sErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	case sErr := <-errCh:
		if sErr != nil {
			logErr("serve error", sErr)
			os.Exit(1)
		}
	}
}
