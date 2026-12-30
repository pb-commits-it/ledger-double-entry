package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.BatchEngine = (*Store)(nil)

func checkIdempotentBatchPG(ctx context.Context, q pgRowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.BatchResult, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRow(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = $1 AND idem_key = $2`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.BatchResult{}, false, nil
	}
	if err != nil {
		return ledger.BatchResult{}, false, err
	}
	if !bytes.Equal(storedHash, reqHash[:]) {
		return ledger.BatchResult{}, false, ledger.ErrIdempotencyConflict
	}
	var res ledger.BatchResult
	if err := json.Unmarshal([]byte(respJSON), &res); err != nil {
		return ledger.BatchResult{}, false, err
	}
	res.Replayed = true
	return res, true, nil
}

func (s *Store) PostBatch(ctx context.Context, cmd ledger.BatchCommand) (ledger.BatchResult, error) {
	validCmd, perEntryDeltas, sortedIDs, err := ledger.ValidateBatchCommand(cmd)
	if err != nil {
		return ledger.BatchResult{}, err
	}
	reqHash := ledger.ComputeBatchRequestHash(validCmd)
	batchID := ledger.DeterministicID("bat", validCmd.TenantID, validCmd.IdempotencyKey)

	if existing, ok, err := checkIdempotentBatchPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	var result ledger.BatchResult
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		result = ledger.BatchResult{}
		if existing, ok, err := checkIdempotentBatchPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 1: Lock all involved accounts in ascending raw byte ("C") order.
		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentBatchPG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		for i, spec := range validCmd.Entries {
			deltas := perEntryDeltas[i]
			entryIDs := make([]string, 0, len(deltas))
			for id := range deltas {
				entryIDs = append(entryIDs, id)
			}
			for _, id := range ledger.CanonicalUniqueAccountIDs(entryIDs) {
				acct := accts[id]
				if acct.currency != spec.Currency {
					return ledger.ErrCurrencyMismatch
				}
				d := deltas[id]
				if acct.postedDebits, err = ledger.CheckedAddInt64(acct.postedDebits, d[0]); err != nil {
					return err
				}
				if acct.postedCredits, err = ledger.CheckedAddInt64(acct.postedCredits, d[1]); err != nil {
					return err
				}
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

		// Re-initialize per-attempt slice cleanly inside retry closure so 40001 retries never duplicate entries.
		entries := make([]ledger.JournalEntry, 0, len(validCmd.Entries))
		for i, spec := range validCmd.Entries {
			entryMeta := spec.MetadataJSON
			if spec.EffectiveAt != nil {
				entryMeta, err = ledger.EmbedEffectiveAtMetadata(spec.MetadataJSON, *spec.EffectiveAt)
				if err != nil {
					return err
				}
			}
			childIdem := fmt.Sprintf("%s%s:%04d", ledger.BatchIdemPrefix, validCmd.IdempotencyKey, i)
			entry, err := appendJournalEntryCorePG(
				ctx, tx, validCmd.TenantID, ledger.EntryTransfer, childIdem,
				"", spec.Currency, spec.Legs, entryMeta,
			)
			if err != nil {
				return err
			}
			if spec.EffectiveAt != nil {
				eff := *spec.EffectiveAt
				entry.EffectiveAt = &eff
				if _, err := tx.Exec(ctx,
					`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES ($1, $2, $3)`,
					validCmd.TenantID, int64(entry.Seq), eff.UnixNano(),
				); err != nil {
					return err
				}
			}
			entries = append(entries, entry)
		}

		committedAt := entries[len(entries)-1].CommittedAt
		res := ledger.BatchResult{
			BatchID:        batchID,
			TenantID:       validCmd.TenantID,
			IdempotencyKey: validCmd.IdempotencyKey,
			Entries:        entries,
			CommittedAt:    committedAt,
			Replayed:       false,
		}
		respBytes, err := json.Marshal(res)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			validCmd.TenantID, validCmd.IdempotencyKey, "post_batch", reqHash[:], string(respBytes), committedAt.UnixNano(),
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, validCmd.TenantID, ledger.EventBatchPosted, batchID,
			entries[0].Seq, committedAt.UnixNano(), res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentBatchPG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
	return result, err
}
