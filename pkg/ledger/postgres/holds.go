package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type holdRowPG struct {
	holdID          string
	debitAccountID  string
	creditAccountID string
	currency        string
	amountMinor     int64
	status          string
	expiresNs       int64
}

func checkIdempotentHoldPG(ctx context.Context, q pgRowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.Hold, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRow(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = $1 AND idem_key = $2`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Hold{}, false, nil
	}
	if err != nil {
		return ledger.Hold{}, false, err
	}
	if !bytes.Equal(storedHash, reqHash[:]) {
		return ledger.Hold{}, false, ledger.ErrIdempotencyConflict
	}
	var hold ledger.Hold
	if err := json.Unmarshal([]byte(respJSON), &hold); err != nil {
		return ledger.Hold{}, false, err
	}
	hold.Replayed = true
	return hold, true, nil
}

func readHoldUnlockedPG(ctx context.Context, q pgRowQuerier, tenantID, holdID string) (holdRowPG, error) {
	var hr holdRowPG
	err := q.QueryRow(ctx,
		`SELECT hold_id, debit_account_id, credit_account_id, currency, amount_minor, status, expires_ns
		 FROM holds WHERE tenant_id = $1 AND hold_id = $2`,
		tenantID, holdID,
	).Scan(&hr.holdID, &hr.debitAccountID, &hr.creditAccountID, &hr.currency, &hr.amountMinor, &hr.status, &hr.expiresNs)
	if errors.Is(err, pgx.ErrNoRows) {
		return holdRowPG{}, ledger.ErrHoldNotFound
	}
	return hr, err
}

func lockHoldForUpdatePG(ctx context.Context, tx pgx.Tx, tenantID, holdID string) (holdRowPG, error) {
	var hr holdRowPG
	err := tx.QueryRow(ctx,
		`SELECT hold_id, debit_account_id, credit_account_id, currency, amount_minor, status, expires_ns
		 FROM holds WHERE tenant_id = $1 AND hold_id = $2 FOR UPDATE`,
		tenantID, holdID,
	).Scan(&hr.holdID, &hr.debitAccountID, &hr.creditAccountID, &hr.currency, &hr.amountMinor, &hr.status, &hr.expiresNs)
	if errors.Is(err, pgx.ErrNoRows) {
		return holdRowPG{}, ledger.ErrHoldNotFound
	}
	return hr, err
}

func (s *Store) PlaceHold(ctx context.Context, cmd ledger.HoldCommand) (ledger.Hold, error) {
	validCmd, err := ledger.ValidateHoldCommand(cmd)
	if err != nil {
		return ledger.Hold{}, err
	}
	reqHash := ledger.ComputeHoldRequestHash(validCmd)

	if existing, ok, err := checkIdempotentHoldPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{validCmd.DebitAccountID, validCmd.CreditAccountID})

	var result ledger.Hold
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		if existing, ok, err := checkIdempotentHoldPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		// Under READ COMMITTED, re-checking idempotency after acquiring Level-1 account locks
		// observes any concurrent sibling that committed while we waited on FOR UPDATE.
		if existing, ok, err := checkIdempotentHoldPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		debAcct := accts[validCmd.DebitAccountID]
		credAcct := accts[validCmd.CreditAccountID]
		if debAcct.currency != validCmd.Currency || credAcct.currency != validCmd.Currency {
			return ledger.ErrCurrencyMismatch
		}

		if debAcct.pendingDebits, err = ledger.CheckedAddInt64(debAcct.pendingDebits, validCmd.AmountMinor); err != nil {
			return err
		}
		if credAcct.pendingCredits, err = ledger.CheckedAddInt64(credAcct.pendingCredits, validCmd.AmountMinor); err != nil {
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
				`UPDATE accounts SET pending_debits = $1, pending_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
				acct.pendingDebits, acct.pendingCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

		nowNs := time.Now().UTC().UnixNano()
		expNs := validCmd.ExpiresAt.UnixNano()
		if _, err := tx.Exec(ctx,
			`INSERT INTO holds (tenant_id, hold_id, idempotency_key, debit_account_id, credit_account_id, currency, amount_minor, captured_minor, status, expires_ns, created_ns, updated_ns, metadata_json)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, $9, $10, $11, $12)`,
			validCmd.TenantID, validCmd.HoldID, validCmd.IdempotencyKey,
			validCmd.DebitAccountID, validCmd.CreditAccountID, validCmd.Currency,
			validCmd.AmountMinor, ledger.HoldStatusActive, expNs, nowNs, nowNs, string(validCmd.MetadataJSON),
		); err != nil {
			return err
		}

		result = ledger.Hold{
			HoldID:          validCmd.HoldID,
			TenantID:        validCmd.TenantID,
			IdempotencyKey:  validCmd.IdempotencyKey,
			DebitAccountID:  validCmd.DebitAccountID,
			CreditAccountID: validCmd.CreditAccountID,
			Currency:        validCmd.Currency,
			AmountMinor:     validCmd.AmountMinor,
			CapturedMinor:   0,
			Status:          ledger.HoldStatusActive,
			ExpiresAt:       time.Unix(0, expNs).UTC(),
			CreatedAt:       time.Unix(0, nowNs).UTC(),
			UpdatedAt:       time.Unix(0, nowNs).UTC(),
			MetadataJSON:    json.RawMessage(validCmd.MetadataJSON),
			Replayed:        false,
		}
		respBytes, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			validCmd.TenantID, validCmd.IdempotencyKey, "place_hold", reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		return appendOutboxEventPG(ctx, tx, validCmd.TenantID, ledger.EventHoldPlaced, validCmd.HoldID, 0, nowNs, result)
	})
	if cname, dup := isUniqueViolationPG(err); dup {
		if existing, ok, rErr := checkIdempotentHoldPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
		if cname == "holds_pkey" {
			return ledger.Hold{}, ledger.ErrHoldExists
		}
	}
	return result, err
}
