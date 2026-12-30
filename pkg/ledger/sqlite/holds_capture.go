package sqlite

import (
	"context"
	"database/sql"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func (s *Store) CaptureHold(ctx context.Context, cmd ledger.CaptureCommand) (ledger.JournalEntry, error) {
	validCmd, err := ledger.ValidateCaptureCommand(cmd)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	reqHash := ledger.ComputeCaptureRequestHash(validCmd)

	if existing, ok, err := checkIdempotentJournal(ctx, s.db, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.JournalEntry
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if existing, ok, err := checkIdempotentJournal(ctx, conn, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}
		hr, err := loadHoldRowSQLite(ctx, conn, validCmd.TenantID, validCmd.HoldID)
		if err != nil {
			return err
		}
		if hr.status != ledger.HoldStatusActive {
			return ledger.ErrHoldNotActive
		}
		if hr.expiresNs <= time.Now().UTC().UnixNano() {
			return ledger.ErrHoldExpired
		}
		if validCmd.AmountMinor > hr.amountMinor {
			return ledger.ErrCaptureExceedsHold
		}

		sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{hr.debitAccountID, hr.creditAccountID})
		accts, err := loadAccountsCanonical(ctx, conn, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}

		debAcct := accts[hr.debitAccountID]
		credAcct := accts[hr.creditAccountID]
		if debAcct.pendingDebits, err = ledger.CheckedSubInt64(debAcct.pendingDebits, hr.amountMinor); err != nil {
			return err
		}
		if credAcct.pendingCredits, err = ledger.CheckedSubInt64(credAcct.pendingCredits, hr.amountMinor); err != nil {
			return err
		}
		if debAcct.pendingDebits < 0 || credAcct.pendingCredits < 0 {
			return ledger.ErrIntegrityViolation
		}
		if debAcct.postedDebits, err = ledger.CheckedAddInt64(debAcct.postedDebits, validCmd.AmountMinor); err != nil {
			return err
		}
		if credAcct.postedCredits, err = ledger.CheckedAddInt64(credAcct.postedCredits, validCmd.AmountMinor); err != nil {
			return err
		}

		for _, id := range sortedIDs {
			acct := accts[id]
			bal, err := ledger.ComputeAccountBalance(
				validCmd.TenantID, acct.accountID, acct.currency, acct.normalSide, acct.enforceNonNeg,
				acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits,
			)
			if err != nil {
				return err
			}
			if acct.enforceNonNeg && bal.Available < 0 {
				return ledger.ErrInsufficientFunds
			}
			if _, err := conn.ExecContext(ctx,
				`UPDATE accounts SET posted_debits = ?, posted_credits = ?, pending_debits = ?, pending_credits = ?
				 WHERE tenant_id = ? AND account_id = ?`,
				acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

		legs := []ledger.Leg{
			{AccountID: hr.debitAccountID, Direction: ledger.Debit, AmountMinor: validCmd.AmountMinor},
			{AccountID: hr.creditAccountID, Direction: ledger.Credit, AmountMinor: validCmd.AmountMinor},
		}
		entry, err := appendJournalEntrySQLite(
			ctx, conn, validCmd.TenantID, ledger.EntryHoldCapture, validCmd.IdempotencyKey,
			hr.holdID, hr.currency, legs, validCmd.MetadataJSON, reqHash,
		)
		if err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE holds SET status = ?, captured_minor = ?, capture_entry_id = ?, updated_ns = ?
			 WHERE tenant_id = ? AND hold_id = ?`,
			ledger.HoldStatusCaptured, validCmd.AmountMinor, entry.EntryID, entry.CommittedAt.UnixNano(), validCmd.TenantID, hr.holdID,
		); err != nil {
			return err
		}
		if err := appendOutboxEventSQLite(
			ctx, conn, validCmd.TenantID, ledger.EventHoldCaptured, hr.holdID,
			entry.Seq, entry.CommittedAt.UnixNano(), entry,
		); err != nil {
			return err
		}
		result = entry
		return nil
	})
	return result, err
}
