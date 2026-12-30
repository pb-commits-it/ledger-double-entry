package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func releaseHoldTxPG(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, holdID, idemKey, entryType, targetStatus string,
	sortedIDs []string,
	reqHash [32]byte,
	maxExpiresNs *int64,
) (ledger.JournalEntry, bool, error) {
	if existing, ok, err := checkIdempotentJournalPG(ctx, tx, tenantID, idemKey, reqHash); err != nil || ok {
		return existing, false, err
	}

	// Level 1: Lock accounts in strict ascending byte ("C") order.
	accts, err := lockAccountsForUpdatePG(ctx, tx, tenantID, sortedIDs)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if existing, ok, err := checkIdempotentJournalPG(ctx, tx, tenantID, idemKey, reqHash); err != nil || ok {
		return existing, false, err
	}

	// Level 2: Lock holds row and verify active status.
	hr, err := lockHoldForUpdatePG(ctx, tx, tenantID, holdID)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if hr.status != ledger.HoldStatusActive {
		return ledger.JournalEntry{}, false, ledger.ErrHoldNotActive
	}
	if maxExpiresNs != nil && hr.expiresNs > *maxExpiresNs {
		return ledger.JournalEntry{}, false, nil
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
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET pending_debits = $1, pending_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
			acct.pendingDebits, acct.pendingCredits, tenantID, id,
		); err != nil {
			return ledger.JournalEntry{}, false, err
		}
	}

	// Level 3: Lock tenant_heads and append hash-chained void/expiry entry.
	entry, err := appendJournalEntryPG(
		ctx, tx, tenantID, entryType, idemKey,
		hr.holdID, hr.currency, []ledger.Leg{}, []byte("{}"), reqHash,
	)
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}

	if _, err := tx.Exec(ctx,
		`UPDATE holds SET status = $1, capture_entry_id = $2, updated_ns = $3 WHERE tenant_id = $4 AND hold_id = $5`,
		targetStatus, entry.EntryID, entry.CommittedAt.UnixNano(), tenantID, hr.holdID,
	); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	evType := ledger.EventHoldVoided
	if entryType == ledger.EntryHoldExpired {
		evType = ledger.EventHoldExpired
	}
	if err := appendOutboxEventPG(
		ctx, tx, tenantID, evType, hr.holdID, entry.Seq, entry.CommittedAt.UnixNano(), entry,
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
	if existing, ok, err := checkIdempotentJournalPG(ctx, s.pool, tID, iKey, reqHash); err != nil || ok {
		return existing, err
	}
	preHold, err := readHoldUnlockedPG(ctx, s.pool, tID, hID)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{preHold.debitAccountID, preHold.creditAccountID})

	var result ledger.JournalEntry
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		var err2 error
		result, _, err2 = releaseHoldTxPG(
			ctx, tx, tID, hID, iKey, ledger.EntryHoldVoid, ledger.HoldStatusVoided, sortedIDs, reqHash, nil,
		)
		return err2
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentJournalPG(ctx, s.pool, tID, iKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
	return result, err
}

func clampSweepAsOf(asOf time.Time) int64 {
	now := time.Now().UTC()
	if asOf.IsZero() || asOf.After(now) {
		return now.UnixNano()
	}
	return asOf.UTC().UnixNano()
}

func (s *Store) SweepExpiredHolds(ctx context.Context, asOf time.Time, limit int) (int, error) {
	return s.sweepExpiredPG(ctx, "", asOf, limit)
}

func (s *Store) SweepTenantExpiredHolds(ctx context.Context, tenantID string, asOf time.Time, limit int) (int, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return 0, err
	}
	return s.sweepExpiredPG(ctx, tID, asOf, limit)
}

func (s *Store) sweepExpiredPG(ctx context.Context, filterTenant string, asOf time.Time, limit int) (int, error) {
	if limit <= 0 {
		limit = 1000
	}
	asOfNs := clampSweepAsOf(asOf)

	type candidate struct {
		tenantID string
		holdID   string
	}
	var (
		rows pgx.Rows
		err  error
	)
	if filterTenant != "" {
		rows, err = s.pool.Query(ctx,
			`SELECT tenant_id, hold_id FROM holds
			 WHERE status = $1 AND tenant_id = $2 AND expires_ns <= $3
			 ORDER BY expires_ns ASC, tenant_id COLLATE "C" ASC, hold_id COLLATE "C" ASC
			 LIMIT $4`,
			ledger.HoldStatusActive, filterTenant, asOfNs, limit,
		)
	} else {
		rows, err = s.pool.Query(ctx,
			`SELECT tenant_id, hold_id FROM holds
			 WHERE status = $1 AND expires_ns <= $2
			 ORDER BY expires_ns ASC, tenant_id COLLATE "C" ASC, hold_id COLLATE "C" ASC
			 LIMIT $3`,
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
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	swept := 0
	for _, c := range candidates {
		preHold, err := readHoldUnlockedPG(ctx, s.pool, c.tenantID, c.holdID)
		if errors.Is(err, ledger.ErrHoldNotFound) {
			continue
		}
		if err != nil {
			return swept, err
		}
		sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{preHold.debitAccountID, preHold.creditAccountID})
		idemKey := "_sys_sweep:" + c.holdID
		reqHash := ledger.ComputeSweepOrVoidHash("sweep_expired:v1", c.tenantID, c.holdID)

		var didRelease bool
		err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
			var rErr error
			_, didRelease, rErr = releaseHoldTxPG(
				ctx, tx, c.tenantID, c.holdID, idemKey, ledger.EntryHoldExpired, ledger.HoldStatusExpired, sortedIDs, reqHash, &asOfNs,
			)
			if errors.Is(rErr, ledger.ErrHoldNotActive) {
				return nil
			}
			return rErr
		})
		if err != nil {
			return swept, err
		}
		if didRelease {
			swept++
		}
	}
	return swept, nil
}
