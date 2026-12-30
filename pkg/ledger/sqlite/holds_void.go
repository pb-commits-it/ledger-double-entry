package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func releaseHoldTxSQLite(
	ctx context.Context,
	conn *sql.Conn,
	tenantID, holdID, idemKey, entryType, targetStatus string,
	reqHash [32]byte,
	maxExpiresNs *int64,
) (ledger.JournalEntry, bool, error) {
	if existing, ok, err := checkIdempotentJournal(ctx, conn, tenantID, idemKey, reqHash); err != nil || ok {
		return existing, false, err
	}

	hr, err := loadHoldRowSQLite(ctx, conn, tenantID, holdID)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if hr.status != ledger.HoldStatusActive {
		return ledger.JournalEntry{}, false, ledger.ErrHoldNotActive
	}
	if maxExpiresNs != nil && hr.expiresNs > *maxExpiresNs {
		return ledger.JournalEntry{}, false, nil
	}

	sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{hr.debitAccountID, hr.creditAccountID})
	accts, err := loadAccountsCanonical(ctx, conn, tenantID, sortedIDs)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}

	debAcct := accts[hr.debitAccountID]
	credAcct := accts[hr.creditAccountID]
	if debAcct.pendingDebits, err = ledger.CheckedSubInt64(debAcct.pendingDebits, hr.amountMinor); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if credAcct.pendingCredits, err = ledger.CheckedSubInt64(credAcct.pendingCredits, hr.amountMinor); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if debAcct.pendingDebits < 0 || credAcct.pendingCredits < 0 {
		return ledger.JournalEntry{}, false, ledger.ErrIntegrityViolation
	}

	for _, id := range sortedIDs {
		acct := accts[id]
		if _, err := conn.ExecContext(ctx,
			`UPDATE accounts SET pending_debits = ?, pending_credits = ? WHERE tenant_id = ? AND account_id = ?`,
			acct.pendingDebits, acct.pendingCredits, tenantID, id,
		); err != nil {
			return ledger.JournalEntry{}, false, err
		}
	}

	entry, err := appendJournalEntrySQLite(
		ctx, conn, tenantID, entryType, idemKey,
		hr.holdID, hr.currency, []ledger.Leg{}, []byte("{}"), reqHash,
	)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}

	if _, err := conn.ExecContext(ctx,
		`UPDATE holds SET status = ?, capture_entry_id = ?, updated_ns = ? WHERE tenant_id = ? AND hold_id = ?`,
		targetStatus, entry.EntryID, entry.CommittedAt.UnixNano(), tenantID, hr.holdID,
	); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	evType := ledger.EventHoldVoided
	if entryType == ledger.EntryHoldExpired {
		evType = ledger.EventHoldExpired
	}
	if err := appendOutboxEventSQLite(
		ctx, conn, tenantID, evType, hr.holdID, entry.Seq, entry.CommittedAt.UnixNano(), entry,
	); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	return entry, true, nil
}

func (s *Store) VoidHold(ctx context.Context, tenantID, holdID, idemKey string) (ledger.JournalEntry, error) {
	tID, hID, iKey, reqHash, err := ledger.ValidateVoidInputs(tenantID, holdID, idemKey)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	if existing, ok, err := checkIdempotentJournal(ctx, s.db, tID, iKey, reqHash); err != nil || ok {
		return existing, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.JournalEntry
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var err2 error
		result, _, err2 = releaseHoldTxSQLite(
			ctx, conn, tID, hID, iKey, ledger.EntryHoldVoid, ledger.HoldStatusVoided, reqHash, nil,
		)
		return err2
	})
	return result, err
}

func clampSweepAsOfSQLite(asOf time.Time) int64 {
	now := time.Now().UTC()
	if asOf.IsZero() || asOf.After(now) {
		return now.UnixNano()
	}
	return asOf.UTC().UnixNano()
}

func (s *Store) SweepExpiredHolds(ctx context.Context, asOf time.Time, limit int) (int, error) {
	return s.sweepExpiredSQLite(ctx, "", asOf, limit)
}

func (s *Store) SweepTenantExpiredHolds(ctx context.Context, tenantID string, asOf time.Time, limit int) (int, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return 0, err
	}
	return s.sweepExpiredSQLite(ctx, tID, asOf, limit)
}

func (s *Store) sweepExpiredSQLite(ctx context.Context, filterTenant string, asOf time.Time, limit int) (int, error) {
	if limit <= 0 {
		limit = 1000
	}
	asOfNs := clampSweepAsOfSQLite(asOf)

	type candidate struct {
		tenantID string
		holdID   string
	}
	var (
		rows *sql.Rows
		err  error
	)
	if filterTenant != "" {
		rows, err = s.db.QueryContext(ctx,
			`SELECT tenant_id, hold_id FROM holds
			 WHERE status = ? AND tenant_id = ? AND expires_ns <= ?
			 ORDER BY expires_ns ASC, tenant_id ASC, hold_id ASC LIMIT ?`,
			ledger.HoldStatusActive, filterTenant, asOfNs, limit,
		)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT tenant_id, hold_id FROM holds
			 WHERE status = ? AND expires_ns <= ?
			 ORDER BY expires_ns ASC, tenant_id ASC, hold_id ASC LIMIT ?`,
			ledger.HoldStatusActive, asOfNs, limit,
		)
	}
	if err != nil {
		return 0, err
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.tenantID, &c.holdID); err != nil {
			_ = rows.Close()
			return 0, err
		}
		candidates = append(candidates, c)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}

	swept := 0
	for _, c := range candidates {
		idemKey := "_sys_sweep:" + c.holdID
		reqHash := ledger.ComputeSweepOrVoidHash("sweep_expired:v1", c.tenantID, c.holdID)
		s.writeMu.Lock()
		var didRelease bool
		err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			var rErr error
			_, didRelease, rErr = releaseHoldTxSQLite(
				ctx, conn, c.tenantID, c.holdID, idemKey, ledger.EntryHoldExpired, ledger.HoldStatusExpired, reqHash, &asOfNs,
			)
			if errors.Is(rErr, ledger.ErrHoldNotActive) {
				return nil
			}
			return rErr
		})
		s.writeMu.Unlock()
		if err != nil {
			return swept, err
		}
		if didRelease {
			swept++
		}
	}
	return swept, nil
}
