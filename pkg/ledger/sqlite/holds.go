package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type holdRow struct {
	holdID          string
	debitAccountID  string
	creditAccountID string
	currency        string
	amountMinor     int64
	status          string
	expiresNs       int64
}

func checkIdempotentHold(ctx context.Context, q rowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.Hold, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRowContext(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = ? AND idem_key = ?`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, sql.ErrNoRows) {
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

func loadHoldRowSQLite(ctx context.Context, q rowQuerier, tenantID, holdID string) (holdRow, error) {
	var hr holdRow
	err := q.QueryRowContext(ctx,
		`SELECT hold_id, debit_account_id, credit_account_id, currency, amount_minor, status, expires_ns
		 FROM holds WHERE tenant_id = ? AND hold_id = ?`,
		tenantID, holdID,
	).Scan(&hr.holdID, &hr.debitAccountID, &hr.creditAccountID, &hr.currency, &hr.amountMinor, &hr.status, &hr.expiresNs)
	if errors.Is(err, sql.ErrNoRows) {
		return holdRow{}, ledger.ErrHoldNotFound
	}
	return hr, err
}

func (s *Store) PlaceHold(ctx context.Context, cmd ledger.HoldCommand) (ledger.Hold, error) {
	validCmd, err := ledger.ValidateHoldCommand(cmd)
	if err != nil {
		return ledger.Hold{}, err
	}
	reqHash := ledger.ComputeHoldRequestHash(validCmd)

	if existing, ok, err := checkIdempotentHold(ctx, s.db, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	sortedIDs := ledger.CanonicalUniqueAccountIDs([]string{validCmd.DebitAccountID, validCmd.CreditAccountID})

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.Hold
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if existing, ok, err := checkIdempotentHold(ctx, conn, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		accts, err := loadAccountsCanonical(ctx, conn, validCmd.TenantID, sortedIDs)
		if err != nil {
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
		}

		for _, id := range sortedIDs {
			acct := accts[id]
			if _, err := conn.ExecContext(ctx,
				`UPDATE accounts SET pending_debits = ?, pending_credits = ? WHERE tenant_id = ? AND account_id = ?`,
				acct.pendingDebits, acct.pendingCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

		nowNs := time.Now().UTC().UnixNano()
		expNs := validCmd.ExpiresAt.UnixNano()
		_, err = conn.ExecContext(ctx,
			`INSERT INTO holds (tenant_id, hold_id, idempotency_key, debit_account_id, credit_account_id, currency, amount_minor, captured_minor, status, expires_ns, created_ns, updated_ns, metadata_json)
			 VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`,
			validCmd.TenantID, validCmd.HoldID, validCmd.IdempotencyKey,
			validCmd.DebitAccountID, validCmd.CreditAccountID, validCmd.Currency,
			validCmd.AmountMinor, ledger.HoldStatusActive, expNs, nowNs, nowNs, string(validCmd.MetadataJSON),
		)
		if isUniqueViolation(err) {
			return ledger.ErrHoldExists
		}
		if err != nil {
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
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES (?, ?, 'place_hold', ?, ?, ?)`,
			validCmd.TenantID, validCmd.IdempotencyKey, reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		return appendOutboxEventSQLite(ctx, conn, validCmd.TenantID, ledger.EventHoldPlaced, validCmd.HoldID, 0, nowNs, result)
	})
	return result, err
}
