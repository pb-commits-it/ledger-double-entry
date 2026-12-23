package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type accountRow struct {
	accountID      string
	currency       string
	normalSide     ledger.NormalSide
	enforceNonNeg  bool
	postedDebits   int64
	postedCredits  int64
	pendingDebits  int64
	pendingCredits int64
}

func isSQLiteBusy(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "sqlite_locked")
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint failed") ||
		strings.Contains(msg, "primary key constraint failed")
}

func isImmutableTriggerErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "append-only")
}

var memDBCounter atomic.Uint64

func buildSQLiteDSN(dsn string) (string, bool) {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" || trimmed == ":memory:" {
		id := memDBCounter.Add(1)
		return fmt.Sprintf("file:ledger_mem_%d?mode=memory&cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(15000)&_txlock=immediate", id), true
	}
	sep := "?"
	if strings.Contains(trimmed, "?") {
		sep = "&"
	}
	return trimmed + sep + "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(15000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-64000)&_txlock=immediate", false
}

// withImmediateTx reuses s.writeConn (caller holds s.writeMu) and starts an explicit
// BEGIN IMMEDIATE transaction so writers serialize cleanly without pool checkout overhead.
func (s *Store) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	const maxBusyRetries = 64
	for attempt := 0; attempt <= maxBusyRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.writeConn == nil {
			c, err := s.db.Conn(ctx)
			if err != nil {
				return err
			}
			s.writeConn = c
		}
		conn := s.writeConn

		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			if isSQLiteBusy(err) && attempt < maxBusyRetries {
				backoff := time.Duration(min(attempt+1, 20)) * time.Millisecond
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(backoff):
					continue
				}
			}
			_ = conn.Close()
			s.writeConn = nil
			return fmt.Errorf("begin immediate: %w", err)
		}

		var err error
		committed := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
					_ = conn.Close()
					s.writeConn = nil
					panic(r)
				}
			}()
			err = fn(conn)
			if err == nil {
				if _, cErr := conn.ExecContext(ctx, "COMMIT"); cErr != nil {
					err = fmt.Errorf("commit: %w", cErr)
				} else {
					committed = true
				}
			}
		}()

		if !committed {
			if _, rbErr := conn.ExecContext(context.Background(), "ROLLBACK"); rbErr != nil {
				_ = conn.Close()
				s.writeConn = nil
			}
		}

		if err != nil && isSQLiteBusy(err) && attempt < maxBusyRetries {
			backoff := time.Duration(min(attempt+1, 20)) * time.Millisecond
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
				continue
			}
		}
		return err
	}
	return fmt.Errorf("sqlite busy retries exhausted")
}

func loadAccountsCanonical(ctx context.Context, conn *sql.Conn, tenantID string, sortedIDs []string) (map[string]*accountRow, error) {
	if len(sortedIDs) == 0 {
		return map[string]*accountRow{}, nil
	}
	placeholders := make([]string, len(sortedIDs))
	args := make([]any, 0, len(sortedIDs)+1)
	args = append(args, tenantID)
	for i, id := range sortedIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	q := `SELECT account_id, currency, normal_side, enforce_non_negative,
	             posted_debits, posted_credits, pending_debits, pending_credits
	      FROM accounts
	      WHERE tenant_id = ? AND account_id IN (` + strings.Join(placeholders, ",") + `)
	      ORDER BY account_id ASC`
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]*accountRow, len(sortedIDs))
	for rows.Next() {
		var r accountRow
		var nonNeg int
		if err := rows.Scan(
			&r.accountID, &r.currency, &r.normalSide, &nonNeg,
			&r.postedDebits, &r.postedCredits, &r.pendingDebits, &r.pendingCredits,
		); err != nil {
			return nil, err
		}
		r.enforceNonNeg = nonNeg != 0
		out[r.accountID] = &r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) != len(sortedIDs) {
		return nil, ledger.ErrAccountNotFound
	}
	return out, nil
}
