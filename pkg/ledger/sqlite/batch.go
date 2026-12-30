package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.BatchEngine = (*Store)(nil)

func checkIdempotentBatchSQLite(ctx context.Context, q rowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.BatchResult, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRowContext(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = ? AND idem_key = ?`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, sql.ErrNoRows) {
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

	if existing, ok, err := checkIdempotentBatchSQLite(ctx, s.db, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.BatchResult
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		result = ledger.BatchResult{}
		if existing, ok, err := checkIdempotentBatchSQLite(ctx, conn, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		accts, err := loadAccountsCanonical(ctx, conn, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}

		// Apply each entry sequentially and enforce currency and non-negative guards after every entry.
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
			if _, err := conn.ExecContext(ctx,
				`UPDATE accounts SET posted_debits = ?, posted_credits = ? WHERE tenant_id = ? AND account_id = ?`,
				acct.postedDebits, acct.postedCredits, validCmd.TenantID, id,
			); err != nil {
				return err
			}
		}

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
			entry, err := appendJournalEntryCoreSQLite(
				ctx, conn, validCmd.TenantID, ledger.EntryTransfer, childIdem,
				"", spec.Currency, spec.Legs, entryMeta,
			)
			if err != nil {
				return err
			}
			if spec.EffectiveAt != nil {
				eff := *spec.EffectiveAt
				entry.EffectiveAt = &eff
				if _, err := conn.ExecContext(ctx,
					`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES (?, ?, ?)`,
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
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES (?, ?, 'post_batch', ?, ?, ?)`,
			validCmd.TenantID, validCmd.IdempotencyKey, reqHash[:], string(respBytes), committedAt.UnixNano(),
		); err != nil {
			return err
		}
		if err := appendOutboxEventSQLite(
			ctx, conn, validCmd.TenantID, ledger.EventBatchPosted, batchID,
			entries[0].Seq, committedAt.UnixNano(), res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
	return result, err
}
