package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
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

// withImmediateTx acquires a single *sql.Conn and starts an explicit BEGIN IMMEDIATE transaction
// so writers serialize cleanly under WAL without SQLite deferred-upgrade deadlocks.
func (s *Store) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	const maxBusyRetries = 64
	for attempt := 0; attempt <= maxBusyRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			_ = conn.Close()
			if isSQLiteBusy(err) && attempt < maxBusyRetries {
				backoff := time.Duration(min(attempt+1, 20)) * time.Millisecond
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(backoff):
					continue
				}
			}
			return fmt.Errorf("begin immediate: %w", err)
		}

		committed := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
					_ = conn.Close()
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
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
		_ = conn.Close()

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
