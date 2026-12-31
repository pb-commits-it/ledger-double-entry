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

var _ ledger.ScheduleEngine = (*Store)(nil)

func checkIdempotentSchedulePG(ctx context.Context, q pgRowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.ScheduledEntry, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRow(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = $1 AND idem_key = $2`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.ScheduledEntry{}, false, nil
	}
	if err != nil {
		return ledger.ScheduledEntry{}, false, err
	}
	if !bytes.Equal(storedHash, reqHash[:]) {
		return ledger.ScheduledEntry{}, false, ledger.ErrIdempotencyConflict
	}
	var entry ledger.ScheduledEntry
	if err := json.Unmarshal([]byte(respJSON), &entry); err != nil {
		return ledger.ScheduledEntry{}, false, err
	}
	entry.Replayed = true
	return entry, true, nil
}

func (s *Store) ScheduleEntry(ctx context.Context, cmd ledger.ScheduledEntryCommand) (ledger.ScheduledEntry, error) {
	validCmd, sortedIDs, err := ledger.ValidateScheduledEntryCommand(cmd)
	if err != nil {
		return ledger.ScheduledEntry{}, err
	}
	reqHash := ledger.ComputeScheduleRequestHash(validCmd)

	if existing, ok, err := checkIdempotentSchedulePG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	legsBytes, err := json.Marshal(validCmd.Legs)
	if err != nil {
		return ledger.ScheduledEntry{}, err
	}

	var result ledger.ScheduledEntry
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		result = ledger.ScheduledEntry{}
		if existing, ok, err := checkIdempotentSchedulePG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 1: Verify accounts exist and match currency in canonical order.
		accts, err := lockAccountsForUpdatePG(ctx, tx, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentSchedulePG(ctx, tx, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}
		for _, id := range sortedIDs {
			if accts[id].currency != validCmd.Currency {
				return ledger.ErrCurrencyMismatch
			}
		}

		nowNs := time.Now().UTC().UnixNano()
		effNs := validCmd.EffectiveAt.UnixNano()
		if _, err := tx.Exec(ctx,
			`INSERT INTO scheduled_entries (
				tenant_id, schedule_id, idempotency_key, currency, legs_json, metadata_json,
				effective_ns, status, posted_entry_id, posted_entry_seq, failure_reason, created_ns, updated_ns
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, '', 0, '', $9, $10)`,
			validCmd.TenantID, validCmd.ScheduleID, validCmd.IdempotencyKey, validCmd.Currency,
			string(legsBytes), string(validCmd.MetadataJSON), effNs, ledger.ScheduleStatusPending, nowNs, nowNs,
		); err != nil {
			return err
		}

		res := ledger.ScheduledEntry{
			ScheduleID:     validCmd.ScheduleID,
			TenantID:       validCmd.TenantID,
			IdempotencyKey: validCmd.IdempotencyKey,
			Currency:       validCmd.Currency,
			Legs:           validCmd.Legs,
			MetadataJSON:   json.RawMessage(validCmd.MetadataJSON),
			EffectiveAt:    time.Unix(0, effNs).UTC(),
			Status:         ledger.ScheduleStatusPending,
			CreatedAt:      time.Unix(0, nowNs).UTC(),
			UpdatedAt:      time.Unix(0, nowNs).UTC(),
			Replayed:       false,
		}
		respBytes, err := json.Marshal(res)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			validCmd.TenantID, validCmd.IdempotencyKey, "schedule_entry", reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, validCmd.TenantID, ledger.EventScheduledCreated, validCmd.ScheduleID,
			0, nowNs, res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup {
		if isIdemConstraint(cname) || cname == "scheduled_entries_pkey" {
			if existing, ok, rErr := checkIdempotentSchedulePG(ctx, s.pool, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); rErr != nil || ok {
				return existing, rErr
			}
		}
		if cname == "scheduled_entries_pkey" {
			return ledger.ScheduledEntry{}, ledger.ErrScheduleExists
		}
	}
	return result, err
}

func (s *Store) MaterializeScheduledEntries(ctx context.Context, tenantID string, asOf time.Time, limit int) (ledger.MaterializeResult, error) {
	var filterTenant string
	if tenantID != "" {
		tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
		if err != nil {
			return ledger.MaterializeResult{}, err
		}
		filterTenant = tID
	}
	if limit <= 0 {
		limit = 1000
	}
	asOfNs := clampSweepAsOf(asOf)

	type candidate struct {
		tenantID   string
		scheduleID string
		legsJSON   string
	}
	var (
		rows pgx.Rows
		err  error
	)
	if filterTenant != "" {
		rows, err = s.pool.Query(ctx,
			`SELECT tenant_id, schedule_id, legs_json FROM scheduled_entries
			 WHERE status = $1 AND tenant_id = $2 AND effective_ns <= $3
			 ORDER BY effective_ns ASC, tenant_id COLLATE "C" ASC, schedule_id COLLATE "C" ASC
			 LIMIT $4`,
			ledger.ScheduleStatusPending, filterTenant, asOfNs, limit,
		)
	} else {
		rows, err = s.pool.Query(ctx,
			`SELECT tenant_id, schedule_id, legs_json FROM scheduled_entries
			 WHERE status = $1 AND effective_ns <= $2
			 ORDER BY effective_ns ASC, tenant_id COLLATE "C" ASC, schedule_id COLLATE "C" ASC
			 LIMIT $3`,
			ledger.ScheduleStatusPending, asOfNs, limit,
		)
	}
	if err != nil {
		return ledger.MaterializeResult{}, err
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.tenantID, &c.scheduleID, &c.legsJSON); err != nil {
			rows.Close()
			return ledger.MaterializeResult{}, err
		}
		candidates = append(candidates, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ledger.MaterializeResult{}, err
	}

	var res ledger.MaterializeResult
	for _, c := range candidates {
		var preLegs []ledger.Leg
		if err := json.Unmarshal([]byte(c.legsJSON), &preLegs); err != nil {
			return res, err
		}
		ids := make([]string, 0, len(preLegs))
		for _, leg := range preLegs {
			ids = append(ids, leg.AccountID)
		}
		sortedIDs := ledger.CanonicalUniqueAccountIDs(ids)

		var outcome string
		err := s.withRetryTx(ctx, func(tx pgx.Tx) error {
			outcome = ""
			// Level 1: Lock involved accounts in ascending raw byte ("C") order.
			accts, err := lockAccountsForUpdatePG(ctx, tx, c.tenantID, sortedIDs)
			if err != nil {
				return err
			}

			// Level 2: Lock scheduled_entries row and re-verify pending status and due timestamp.
			var currency, legsJSON, metaJSON, status string
			var effNs int64
			err = tx.QueryRow(ctx,
				`SELECT currency, legs_json, metadata_json, effective_ns, status
				 FROM scheduled_entries WHERE tenant_id = $1 AND schedule_id = $2 FOR UPDATE`,
				c.tenantID, c.scheduleID,
			).Scan(&currency, &legsJSON, &metaJSON, &effNs, &status)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if status != ledger.ScheduleStatusPending || effNs > asOfNs {
				return nil
			}

			// Reconcile out-of-band status resets before validating funds or mutating balances.
			schedIdemKey := ledger.ScheduleIdemPrefix + c.scheduleID
			schedEntryID := ledger.DeterministicID("jrn", c.tenantID, schedIdemKey)
			var existingEntryID string
			var existingSeq int64
			err = tx.QueryRow(ctx,
				`SELECT entry_id, seq FROM journal_entries
				 WHERE tenant_id = $1 AND (idempotency_key = $2 OR entry_id = $3)`,
				c.tenantID, schedIdemKey, schedEntryID,
			).Scan(&existingEntryID, &existingSeq)
			if err == nil {
				nowNs := time.Now().UTC().UnixNano()
				if _, err := tx.Exec(ctx,
					`UPDATE scheduled_entries SET status = $1, posted_entry_id = $2, posted_entry_seq = $3, updated_ns = $4
					 WHERE tenant_id = $5 AND schedule_id = $6`,
					ledger.ScheduleStatusPosted, existingEntryID, existingSeq, nowNs, c.tenantID, c.scheduleID,
				); err != nil {
					return err
				}
				outcome = "skipped"
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}

			var legs []ledger.Leg
			if err := json.Unmarshal([]byte(legsJSON), &legs); err != nil {
				return err
			}
			deltas := make(map[string][2]int64, len(legs))
			for _, leg := range legs {
				pair := deltas[leg.AccountID]
				if leg.Direction == ledger.Debit {
					if pair[0], err = ledger.CheckedAddInt64(pair[0], leg.AmountMinor); err != nil {
						return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, err.Error(), &outcome)
					}
				} else {
					if pair[1], err = ledger.CheckedAddInt64(pair[1], leg.AmountMinor); err != nil {
						return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, err.Error(), &outcome)
					}
				}
				deltas[leg.AccountID] = pair
			}

			for _, id := range sortedIDs {
				acct := accts[id]
				if acct.currency != currency {
					return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, ledger.ErrCurrencyMismatch.Error(), &outcome)
				}
				d := deltas[id]
				if acct.postedDebits, err = ledger.CheckedAddInt64(acct.postedDebits, d[0]); err != nil {
					return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				if acct.postedCredits, err = ledger.CheckedAddInt64(acct.postedCredits, d[1]); err != nil {
					return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				bal, err := ledger.ComputeAccountBalance(
					c.tenantID, acct.accountID, acct.currency, acct.normalSide, acct.enforceNonNeg,
					acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits,
				)
				if err != nil {
					return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				if acct.enforceNonNeg && bal.Available < 0 {
					return markScheduleFailedPG(ctx, tx, c.tenantID, c.scheduleID, ledger.ErrInsufficientFunds.Error(), &outcome)
				}
			}

			for _, id := range sortedIDs {
				acct := accts[id]
				if _, err := tx.Exec(ctx,
					`UPDATE accounts SET posted_debits = $1, posted_credits = $2 WHERE tenant_id = $3 AND account_id = $4`,
					acct.postedDebits, acct.postedCredits, c.tenantID, id,
				); err != nil {
					return err
				}
			}

			effTime := time.Unix(0, effNs).UTC()
			entryMeta, err := ledger.EmbedEffectiveAtMetadata([]byte(metaJSON), effTime)
			if err != nil {
				return err
			}
			// Level 3: Lock tenant_heads and append scheduled journal entry.
			entry, err := appendJournalEntryCorePG(
				ctx, tx, c.tenantID, ledger.EntryTransfer,
				schedIdemKey, "", currency, legs, entryMeta,
			)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES ($1, $2, $3)`,
				c.tenantID, int64(entry.Seq), effNs,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				`UPDATE scheduled_entries SET status = $1, posted_entry_id = $2, posted_entry_seq = $3, updated_ns = $4
				 WHERE tenant_id = $5 AND schedule_id = $6`,
				ledger.ScheduleStatusPosted, entry.EntryID, int64(entry.Seq), entry.CommittedAt.UnixNano(), c.tenantID, c.scheduleID,
			); err != nil {
				return err
			}
			if err := appendOutboxEventPG(
				ctx, tx, c.tenantID, ledger.EventScheduledMaterialized, c.scheduleID,
				entry.Seq, entry.CommittedAt.UnixNano(), map[string]any{
					"schedule_id":      c.scheduleID,
					"posted_entry_id":  entry.EntryID,
					"posted_entry_seq": entry.Seq,
				},
			); err != nil {
				return err
			}
			outcome = "posted"
			return nil
		})
		if cname, dup := isUniqueViolationPG(err); dup && isJournalDupConstraint(cname) {
			err = s.reconcileCollidedSchedulePG(ctx, c.tenantID, c.scheduleID, sortedIDs)
			outcome = "skipped"
		}
		if err != nil {
			return res, err
		}
		switch outcome {
		case "posted":
			res.Posted++
		case "failed":
			res.Failed++
		}
	}
	return res, nil
}

func (s *Store) reconcileCollidedSchedulePG(ctx context.Context, tenantID, scheduleID string, sortedIDs []string) error {
	schedIdemKey := ledger.ScheduleIdemPrefix + scheduleID
	schedEntryID := ledger.DeterministicID("jrn", tenantID, schedIdemKey)
	return s.withRetryTx(ctx, func(tx pgx.Tx) error {
		if _, err := lockAccountsForUpdatePG(ctx, tx, tenantID, sortedIDs); err != nil {
			return err
		}
		var status string
		err := tx.QueryRow(ctx,
			`SELECT status FROM scheduled_entries WHERE tenant_id = $1 AND schedule_id = $2 FOR UPDATE`,
			tenantID, scheduleID,
		).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != ledger.ScheduleStatusPending) {
			return nil
		}
		if err != nil {
			return err
		}
		var existingEntryID string
		var existingSeq int64
		err = tx.QueryRow(ctx,
			`SELECT entry_id, seq FROM journal_entries
			 WHERE tenant_id = $1 AND (idempotency_key = $2 OR entry_id = $3)`,
			tenantID, schedIdemKey, schedEntryID,
		).Scan(&existingEntryID, &existingSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		nowNs := time.Now().UTC().UnixNano()
		_, err = tx.Exec(ctx,
			`UPDATE scheduled_entries SET status = $1, posted_entry_id = $2, posted_entry_seq = $3, updated_ns = $4
			 WHERE tenant_id = $5 AND schedule_id = $6`,
			ledger.ScheduleStatusPosted, existingEntryID, existingSeq, nowNs, tenantID, scheduleID,
		)
		return err
	})
}

func markScheduleFailedPG(ctx context.Context, tx pgx.Tx, tenantID, scheduleID, reason string, outcome *string) error {
	nowNs := time.Now().UTC().UnixNano()
	if _, err := tx.Exec(ctx,
		`UPDATE scheduled_entries SET status = $1, failure_reason = $2, updated_ns = $3 WHERE tenant_id = $4 AND schedule_id = $5`,
		ledger.ScheduleStatusFailed, reason, nowNs, tenantID, scheduleID,
	); err != nil {
		return err
	}
	if err := appendOutboxEventPG(
		ctx, tx, tenantID, ledger.EventScheduledFailed, scheduleID,
		0, nowNs, map[string]any{
			"schedule_id":    scheduleID,
			"failure_reason": reason,
		},
	); err != nil {
		return err
	}
	*outcome = "failed"
	return nil
}

func (s *Store) CancelScheduledEntry(ctx context.Context, tenantID, scheduleID, idemKey string) (ledger.ScheduledEntry, error) {
	tID, sID, iKey, reqHash, err := ledger.ValidateCancelScheduleInputs(tenantID, scheduleID, idemKey)
	if err != nil {
		return ledger.ScheduledEntry{}, err
	}
	if existing, ok, err := checkIdempotentSchedulePG(ctx, s.pool, tID, iKey, reqHash); err != nil || ok {
		return existing, err
	}

	var result ledger.ScheduledEntry
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		result = ledger.ScheduledEntry{}
		if existing, ok, err := checkIdempotentSchedulePG(ctx, tx, tID, iKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		// Level 2: Acquire scheduled_entries FOR UPDATE directly (no Level-1 accounts lock needed),
		// then immediately re-check idempotency_keys under READ COMMITTED before checking status.
		var origIdem, currency, legsJSON, metaJSON, status, postedID, failReason string
		var effNs, postedSeq, createdNs, updatedNs int64
		err := tx.QueryRow(ctx,
			`SELECT idempotency_key, currency, legs_json, metadata_json, effective_ns, status,
			        posted_entry_id, posted_entry_seq, failure_reason, created_ns, updated_ns
			 FROM scheduled_entries WHERE tenant_id = $1 AND schedule_id = $2 FOR UPDATE`,
			tID, sID,
		).Scan(&origIdem, &currency, &legsJSON, &metaJSON, &effNs, &status, &postedID, &postedSeq, &failReason, &createdNs, &updatedNs)
		if errors.Is(err, pgx.ErrNoRows) {
			return ledger.ErrScheduleNotFound
		}
		if err != nil {
			return err
		}
		if existing, ok, err := checkIdempotentSchedulePG(ctx, tx, tID, iKey, reqHash); err != nil || ok {
			result = existing
			return err
		}
		if status != ledger.ScheduleStatusPending {
			return ledger.ErrScheduleNotPending
		}

		nowNs := time.Now().UTC().UnixNano()
		if _, err := tx.Exec(ctx,
			`UPDATE scheduled_entries SET status = $1, updated_ns = $2 WHERE tenant_id = $3 AND schedule_id = $4`,
			ledger.ScheduleStatusCanceled, nowNs, tID, sID,
		); err != nil {
			return err
		}
		var legs []ledger.Leg
		if err := json.Unmarshal([]byte(legsJSON), &legs); err != nil {
			return err
		}
		res := ledger.ScheduledEntry{
			ScheduleID:     sID,
			TenantID:       tID,
			IdempotencyKey: origIdem,
			Currency:       currency,
			Legs:           legs,
			MetadataJSON:   json.RawMessage(metaJSON),
			EffectiveAt:    time.Unix(0, effNs).UTC(),
			Status:         ledger.ScheduleStatusCanceled,
			PostedEntryID:  postedID,
			PostedEntrySeq: uint64(postedSeq),
			FailureReason:  failReason,
			CreatedAt:      time.Unix(0, createdNs).UTC(),
			UpdatedAt:      time.Unix(0, nowNs).UTC(),
			Replayed:       false,
		}
		respBytes, err := json.Marshal(res)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			tID, iKey, "cancel_schedule", reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		if err := appendOutboxEventPG(
			ctx, tx, tID, ledger.EventScheduledCanceled, sID,
			0, nowNs, res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
	if cname, dup := isUniqueViolationPG(err); dup && isIdemConstraint(cname) {
		if existing, ok, rErr := checkIdempotentSchedulePG(ctx, s.pool, tID, iKey, reqHash); rErr != nil || ok {
			return existing, rErr
		}
	}
	return result, err
}
