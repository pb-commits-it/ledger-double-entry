package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func (s *Store) CaptureHold(ctx context.Context, cmd ledger.CaptureCommand) (ledger.JournalEntry, error) {
	validCmd, err := ledger.ValidateCaptureCommand(cmd)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	reqHash := ledger.ComputeCaptureRequestHash(validCmd)

	if existing, ok, err := checkIdempotentJournalPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	// Unlocked pre-read discovers immutable (debit_account_id, credit_account_id) so Level 1
	// account locks can be acquired strictly before Level 2 holds FOR UPDATE lock.
	preHold, err := readHoldUnlockedPG(ctx, s.pool, validCmd.TenantID, validCmd.HoldID)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{preHold.debitAccountID, preHold.creditAccountID})

	var result ledger.JournalEntry
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		if existing, ok, err := checkIdempotentJournalPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 1: Lock accounts in strict ascending byte ("C") order.
		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentJournalPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 2: Lock holds row and re-verify active status + expiry + capture ceiling.
		hr, err := lockHoldForUpdatePG(ctx, tx, validCmd.TenantID, validCmd.HoldID)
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
			if _, err := tx.Exec(ctx,
				`UPDATE accounts SET posted_debits = $1, posted_credits = $2, pending_debits = $3, pending_credits = $4
				 WHERE tenant_id = $5 AND account_id = $6`,
				acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

		legs := []ledger.Leg{
			{AccountID: hr.debitAccountID, Direction: ledger.Debit, AmountMinor: validCmd.AmountMinor},
			{AccountID: hr.creditAccountID, Direction: ledger.Credit, AmountMinor: validCmd.AmountMinor},
		}
		// Level 3: Lock tenant_heads and append hash-chained journal entry.
		entry, err := appendJournalEntryPG(
			ctx, tx, validCmd.TenantID, ledger.EntryHoldCapture, validCmd.IdempotencyKey,
			hr.holdID, hr.currency, legs, validCmd.MetadataJSON, reqHash,
		)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE holds SET status = $1, captured_minor = $2, capture_entry_id = $3, updated_ns = $4
			 WHERE tenant_id = $5 AND hold_id = $6`,
			ledger.HoldStatusCaptured, validCmd.AmountMinor, entry.EntryID, entry.CommittedAt.UnixNano(), validCmd.TenantID, hr.holdID,
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, validCmd.TenantID, ledger.EventHoldCaptured, hr.holdID,
			entry.Seq, entry.CommittedAt.UnixNano(), entry,
		); err != nil {
			return err
		}
		result = entry
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentJournalPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
	return result, err
}
