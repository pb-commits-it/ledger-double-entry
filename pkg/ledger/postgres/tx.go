package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type accountRowPG struct {
	accountID      string
	currency       string
	normalSide     ledger.NormalSide
	enforceNonNeg  bool
	postedDebits   int64
	postedCredits  int64
	pendingDebits  int64
	pendingCredits int64
}

func isRetryablePGError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return false
}

func isUniqueViolationPG(err error) (string, bool) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return pgErr.ConstraintName, true
	}
	return "", false
}

func isIdemConstraint(name string) bool {
	return name == "idempotency_keys_pkey" ||
		name == "journal_entries_tenant_id_entry_id_key" ||
		name == "journal_entries_tenant_id_idempotency_key_key" ||
		name == "holds_tenant_id_idempotency_key_key" ||
		name == "fx_conversions_pkey" ||
		name == "fx_conversions_tenant_id_idempotency_key_key" ||
		name == "scheduled_entries_tenant_id_idempotency_key_key"
}

func isJournalDupConstraint(name string) bool {
	return name == "journal_entries_tenant_id_entry_id_key" ||
		name == "journal_entries_tenant_id_idempotency_key_key"
}

// withRetryTx executes fn inside a PostgreSQL transaction and transparently retries
// SQLSTATE 40001 (serialization_failure) and 40P01 (deadlock_detected) with integer jitter.
func (s *Store) withRetryTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	maxRetries := s.maxRetries
	if maxRetries <= 0 {
		maxRetries = 32
	}
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: s.isoLevel})
		if err != nil {
			return err
		}

		committed := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					_ = tx.Rollback(context.Background())
					panic(r)
				}
			}()
			err = fn(tx)
			if err == nil {
				if cErr := tx.Commit(ctx); cErr != nil {
					err = cErr
				} else {
					committed = true
				}
			}
		}()

		if !committed {
			_ = tx.Rollback(context.Background())
		}

		if err != nil && isRetryablePGError(err) && attempt < maxRetries {
			baseMs := min(1<<min(attempt, 4), 16)
			jitterUs := int64(baseMs)*500 + rand.Int64N(int64(baseMs)*500+1)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(jitterUs) * time.Microsecond):
				continue
			}
		}
		return err
	}
	return fmt.Errorf("postgres serialization retries exhausted")
}

// lockAccountsForUpdatePG acquires row-level FOR UPDATE locks in strict ascending raw byte ("C") order.
func lockAccountsForUpdatePG(ctx context.Context, tx pgx.Tx, tenantID string, sortedIDs []string) (map[string]*accountRowPG, error) {
	if len(sortedIDs) == 0 {
		return map[string]*accountRowPG{}, nil
	}
	rows, err := tx.Query(ctx,
		`SELECT account_id, currency, normal_side, enforce_non_negative,
		        posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts
		 WHERE tenant_id = $1 AND account_id = ANY($2)
		 ORDER BY account_id COLLATE "C" ASC
		 FOR UPDATE`,
		tenantID, sortedIDs,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]*accountRowPG, len(sortedIDs))
	for rows.Next() {
		var r accountRowPG
		if err := rows.Scan(
			&r.accountID, &r.currency, &r.normalSide, &r.enforceNonNeg,
			&r.postedDebits, &r.postedCredits, &r.pendingDebits, &r.pendingCredits,
		); err != nil {
			return nil, err
		}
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
