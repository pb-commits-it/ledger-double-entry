package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.FXEngine = (*Store)(nil)

func checkIdempotentFXPG(ctx context.Context, q pgRowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.FXConversion, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRow(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = $1 AND idem_key = $2`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.FXConversion{}, false, nil
	}
	if err != nil {
		return ledger.FXConversion{}, false, err
	}
	if !bytes.Equal(storedHash, reqHash[:]) {
		return ledger.FXConversion{}, false, ledger.ErrIdempotencyConflict
	}
	var conv ledger.FXConversion
	if err := json.Unmarshal([]byte(respJSON), &conv); err != nil {
		return ledger.FXConversion{}, false, err
	}
	conv.Replayed = true
	return conv, true, nil
}

func (s *Store) ConvertFX(ctx context.Context, cmd ledger.FXConvertCommand) (ledger.FXConversion, error) {
	validCmd, quote, err := ledger.ValidateFXConvertCommand(cmd)
	if err != nil {
		return ledger.FXConversion{}, err
	}
	reqHash := ledger.ComputeFXRequestHash(validCmd)

	if existing, ok, err := checkIdempotentFXPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	rawIDs := []string{
		validCmd.SourceAccountID,
		validCmd.SourceClearingAccountID,
		validCmd.DestClearingAccountID,
		validCmd.DestAccountID,
		validCmd.RoundingAccountID,
	}
	if validCmd.FeeAccountID != "" {
		rawIDs = append(rawIDs, validCmd.FeeAccountID)
	}
	sortedIDs := ledger.CanonicalUniqueAccountIDs(rawIDs)
	srcLegs, dstLegs := ledger.BuildFXLegs(validCmd, quote)
	conversionID := ledger.DeterministicID("fx", validCmd.TenantID, validCmd.IdempotencyKey)

	baseTerms := ledger.FXTerms{
		ConversionID:            conversionID,
		SourceAccountID:         validCmd.SourceAccountID,
		SourceClearingAccountID: validCmd.SourceClearingAccountID,
		FeeAccountID:            validCmd.FeeAccountID,
		DestClearingAccountID:   validCmd.DestClearingAccountID,
		DestAccountID:           validCmd.DestAccountID,
		RoundingAccountID:       validCmd.RoundingAccountID,
		SourceCurrency:          validCmd.SourceCurrency,
		DestCurrency:            validCmd.DestCurrency,
		SourceAmountMinor:       validCmd.SourceAmountMinor,
		FeeMinor:                validCmd.FeeMinor,
		NetSourceMinor:          quote.NetSourceMinor,
		BaseDestMinor:           quote.BaseDestMinor,
		RoundingDeltaMinor:      quote.RoundingDeltaMinor,
		DestAmountMinor:         quote.DestAmountMinor,
		RateNum:                 validCmd.RateNum,
		RateDen:                 validCmd.RateDen,
		RemainderNum:            quote.RemainderNum,
		RoundingMode:            validCmd.RoundingMode,
	}
	srcTerms := baseTerms
	srcTerms.Side = "source"
	srcMeta, err := ledger.EmbedFXMetadata(validCmd.MetadataJSON, srcTerms)
	if err != nil {
		return ledger.FXConversion{}, err
	}
	dstTerms := baseTerms
	dstTerms.Side = "dest"
	dstMeta, err := ledger.EmbedFXMetadata(validCmd.MetadataJSON, dstTerms)
	if err != nil {
		return ledger.FXConversion{}, err
	}

	var result ledger.FXConversion
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		result = ledger.FXConversion{}
		if existing, ok, err := checkIdempotentFXPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 1: Lock all involved accounts across both currencies in ascending byte order.
		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentFXPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		if accts[validCmd.SourceAccountID].currency != validCmd.SourceCurrency ||
			accts[validCmd.SourceClearingAccountID].currency != validCmd.SourceCurrency {
			return ledger.ErrCurrencyMismatch
		}
		if validCmd.FeeAccountID != "" && accts[validCmd.FeeAccountID].currency != validCmd.SourceCurrency {
			return ledger.ErrCurrencyMismatch
		}
		if accts[validCmd.DestClearingAccountID].currency != validCmd.DestCurrency ||
			accts[validCmd.DestAccountID].currency != validCmd.DestCurrency ||
			accts[validCmd.RoundingAccountID].currency != validCmd.DestCurrency {
			return ledger.ErrCurrencyMismatch
		}

		applyLegs := func(legs []ledger.Leg) error {
			for _, leg := range legs {
				acct := accts[leg.AccountID]
				if leg.Direction == ledger.Debit {
					if acct.postedDebits, err = ledger.CheckedAddInt64(acct.postedDebits, leg.AmountMinor); err != nil {
						return err
					}
				} else {
					if acct.postedCredits, err = ledger.CheckedAddInt64(acct.postedCredits, leg.AmountMinor); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if err := applyLegs(srcLegs); err != nil {
			return err
		}
		if err := applyLegs(dstLegs); err != nil {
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
			if _, err := tx.Exec(ctx,
				`UPDATE accounts SET posted_debits = $1, posted_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
				acct.postedDebits, acct.postedCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

		// Level 3: Lock tenant_heads and append consecutive source and destination journal entries.
		srcEntry, err := appendJournalEntryCorePG(
			ctx, tx, validCmd.TenantID, ledger.EntryTransfer,
			ledger.FXSourceIdemPrefix+validCmd.IdempotencyKey, "",
			validCmd.SourceCurrency, srcLegs, srcMeta,
		)
		if err != nil {
			return err
		}
		dstEntry, err := appendJournalEntryCorePG(
			ctx, tx, validCmd.TenantID, ledger.EntryTransfer,
			ledger.FXDestIdemPrefix+validCmd.IdempotencyKey, "",
			validCmd.DestCurrency, dstLegs, dstMeta,
		)
		if err != nil {
			return err
		}

		committedNs := dstEntry.CommittedAt.UnixNano()
		if _, err := tx.Exec(ctx,
			`INSERT INTO fx_conversions (
				tenant_id, conversion_id, idempotency_key, source_entry_seq, dest_entry_seq,
				source_account_id, source_clearing_account_id, fee_account_id,
				dest_clearing_account_id, dest_account_id, rounding_account_id,
				source_currency, dest_currency,
				source_amount_minor, fee_minor, net_source_minor,
				base_dest_minor, rounding_delta_minor, dest_amount_minor,
				rate_num, rate_den, remainder_num, rounding_mode, committed_ns
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)`,
			validCmd.TenantID, conversionID, validCmd.IdempotencyKey, int64(srcEntry.Seq), int64(dstEntry.Seq),
			validCmd.SourceAccountID, validCmd.SourceClearingAccountID, validCmd.FeeAccountID,
			validCmd.DestClearingAccountID, validCmd.DestAccountID, validCmd.RoundingAccountID,
			validCmd.SourceCurrency, validCmd.DestCurrency,
			validCmd.SourceAmountMinor, validCmd.FeeMinor, quote.NetSourceMinor,
			quote.BaseDestMinor, quote.RoundingDeltaMinor, quote.DestAmountMinor,
			validCmd.RateNum, validCmd.RateDen, quote.RemainderNum, string(validCmd.RoundingMode), committedNs,
		); err != nil {
			return err
		}

		conv := ledger.FXConversion{
			ConversionID:            conversionID,
			TenantID:                validCmd.TenantID,
			IdempotencyKey:          validCmd.IdempotencyKey,
			SourceAccountID:         validCmd.SourceAccountID,
			SourceClearingAccountID: validCmd.SourceClearingAccountID,
			FeeAccountID:            validCmd.FeeAccountID,
			DestClearingAccountID:   validCmd.DestClearingAccountID,
			DestAccountID:           validCmd.DestAccountID,
			RoundingAccountID:       validCmd.RoundingAccountID,
			SourceCurrency:          validCmd.SourceCurrency,
			DestCurrency:            validCmd.DestCurrency,
			SourceAmountMinor:       validCmd.SourceAmountMinor,
			FeeMinor:                validCmd.FeeMinor,
			NetSourceMinor:          quote.NetSourceMinor,
			BaseDestMinor:           quote.BaseDestMinor,
			RoundingDeltaMinor:      quote.RoundingDeltaMinor,
			DestAmountMinor:         quote.DestAmountMinor,
			RateNum:                 validCmd.RateNum,
			RateDen:                 validCmd.RateDen,
			RemainderNum:            quote.RemainderNum,
			RoundingMode:            validCmd.RoundingMode,
			SourceEntry:             srcEntry,
			DestEntry:               dstEntry,
			CommittedAt:             dstEntry.CommittedAt,
			Replayed:                false,
		}
		respBytes, err := json.Marshal(conv)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			validCmd.TenantID, validCmd.IdempotencyKey, "fx_convert", reqHash[:], string(respBytes), committedNs,
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, validCmd.TenantID, ledger.EventFXConverted, conversionID,
			srcEntry.Seq, committedNs, conv,
		); err != nil {
			return err
		}
		result = conv
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentFXPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
	return result, err
}
