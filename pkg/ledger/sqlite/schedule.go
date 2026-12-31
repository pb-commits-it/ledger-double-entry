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

var _ ledger.ScheduleEngine = (*Store)(nil)

var errScheduleAlreadyPosted = errors.New("scheduled entry already posted")

func checkIdempotentScheduleSQLite(ctx context.Context, q rowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.ScheduledEntry, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRowContext(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = ? AND idem_key = ?`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, sql.ErrNoRows) {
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

	if existing, ok, err := checkIdempotentScheduleSQLite(ctx, s.db, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
		return existing, err
	}

	legsBytes, err := json.Marshal(validCmd.Legs)
	if err != nil {
		return ledger.ScheduledEntry{}, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.ScheduledEntry
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		result = ledger.ScheduledEntry{}
		if existing, ok, err := checkIdempotentScheduleSQLite(ctx, conn, validCmd.TenantID, validCmd.IdempotencyKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		accts, err := loadAccountsCanonical(ctx, conn, validCmd.TenantID, sortedIDs)
		if err != nil {
			return err
		}
		for _, id := range sortedIDs {
			if accts[id].currency != validCmd.Currency {
				return ledger.ErrCurrencyMismatch
			}
		}

		nowNs := time.Now().UTC().UnixNano()
		effNs := validCmd.EffectiveAt.UnixNano()
		_, err = conn.ExecContext(ctx,
			`INSERT INTO scheduled_entries (
				tenant_id, schedule_id, idempotency_key, currency, legs_json, metadata_json,
				effective_ns, status, posted_entry_id, posted_entry_seq, failure_reason, created_ns, updated_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, '', ?, ?)`,
			validCmd.TenantID, validCmd.ScheduleID, validCmd.IdempotencyKey, validCmd.Currency,
			string(legsBytes), string(validCmd.MetadataJSON), effNs, ledger.ScheduleStatusPending, nowNs, nowNs,
		)
		if isUniqueViolation(err) {
			return ledger.ErrScheduleExists
		}
		if err != nil {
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
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES (?, ?, 'schedule_entry', ?, ?, ?)`,
			validCmd.TenantID, validCmd.IdempotencyKey, reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		if err := appendOutboxEventSQLite(
			ctx, conn, validCmd.TenantID, ledger.EventScheduledCreated, validCmd.ScheduleID,
			0, nowNs, res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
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
	asOfNs := clampSweepAsOfSQLite(asOf)

	type candidate struct {
		tenantID   string
		scheduleID string
	}
	var (
		rows *sql.Rows
		err  error
	)
	if filterTenant != "" {
		rows, err = s.db.QueryContext(ctx,
			`SELECT tenant_id, schedule_id FROM scheduled_entries
			 WHERE status = ? AND tenant_id = ? AND effective_ns <= ?
			 ORDER BY effective_ns ASC, tenant_id ASC, schedule_id ASC LIMIT ?`,
			ledger.ScheduleStatusPending, filterTenant, asOfNs, limit,
		)
	} else {
		rows, err = s.db.QueryContext(ctx,
			`SELECT tenant_id, schedule_id FROM scheduled_entries
			 WHERE status = ? AND effective_ns <= ?
			 ORDER BY effective_ns ASC, tenant_id ASC, schedule_id ASC LIMIT ?`,
			ledger.ScheduleStatusPending, asOfNs, limit,
		)
	}
	if err != nil {
		return ledger.MaterializeResult{}, err
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.tenantID, &c.scheduleID); err != nil {
			_ = rows.Close()
			return ledger.MaterializeResult{}, err
		}
		candidates = append(candidates, c)
	}
	if err := rows.Close(); err != nil {
		return ledger.MaterializeResult{}, err
	}
	if err := rows.Err(); err != nil {
		return ledger.MaterializeResult{}, err
	}

	var res ledger.MaterializeResult
	for _, c := range candidates {
		s.writeMu.Lock()
		var outcome string
		err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
			outcome = ""
			var currency, legsJSON, metaJSON, status string
			var effNs int64
			err := conn.QueryRowContext(ctx,
				`SELECT currency, legs_json, metadata_json, effective_ns, status
				 FROM scheduled_entries WHERE tenant_id = ? AND schedule_id = ?`,
				c.tenantID, c.scheduleID,
			).Scan(&currency, &legsJSON, &metaJSON, &effNs, &status)
			if errors.Is(err, sql.ErrNoRows) {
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
			err = conn.QueryRowContext(ctx,
				`SELECT entry_id, seq FROM journal_entries
				 WHERE tenant_id = ? AND (idempotency_key = ? OR entry_id = ?)`,
				c.tenantID, schedIdemKey, schedEntryID,
			).Scan(&existingEntryID, &existingSeq)
			if err == nil {
				nowNs := time.Now().UTC().UnixNano()
				if _, err := conn.ExecContext(ctx,
					`UPDATE scheduled_entries SET status = ?, posted_entry_id = ?, posted_entry_seq = ?, updated_ns = ?
					 WHERE tenant_id = ? AND schedule_id = ?`,
					ledger.ScheduleStatusPosted, existingEntryID, existingSeq, nowNs, c.tenantID, c.scheduleID,
				); err != nil {
					return err
				}
				outcome = "skipped"
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}

			var legs []ledger.Leg
			if err := json.Unmarshal([]byte(legsJSON), &legs); err != nil {
				return err
			}
			deltas := make(map[string][2]int64, len(legs))
			ids := make([]string, 0, len(legs))
			for _, leg := range legs {
				pair := deltas[leg.AccountID]
				if leg.Direction == ledger.Debit {
					if pair[0], err = ledger.CheckedAddInt64(pair[0], leg.AmountMinor); err != nil {
						return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
					}
				} else {
					if pair[1], err = ledger.CheckedAddInt64(pair[1], leg.AmountMinor); err != nil {
						return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
					}
				}
				deltas[leg.AccountID] = pair
				ids = append(ids, leg.AccountID)
			}
			sortedIDs := ledger.CanonicalUniqueAccountIDs(ids)

			accts, err := loadAccountsCanonical(ctx, conn, c.tenantID, sortedIDs)
			if err != nil {
				if errors.Is(err, ledger.ErrAccountNotFound) {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				return err
			}
			for _, id := range sortedIDs {
				acct := accts[id]
				if acct.currency != currency {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, ledger.ErrCurrencyMismatch.Error(), &outcome)
				}
				d := deltas[id]
				if acct.postedDebits, err = ledger.CheckedAddInt64(acct.postedDebits, d[0]); err != nil {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				if acct.postedCredits, err = ledger.CheckedAddInt64(acct.postedCredits, d[1]); err != nil {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				bal, err := ledger.ComputeAccountBalance(
					c.tenantID, acct.accountID, acct.currency, acct.normalSide, acct.enforceNonNeg,
					acct.postedDebits, acct.postedCredits, acct.pendingDebits, acct.pendingCredits,
				)
				if err != nil {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, err.Error(), &outcome)
				}
				if acct.enforceNonNeg && bal.Available < 0 {
					return markScheduleFailedSQLite(ctx, conn, c.tenantID, c.scheduleID, ledger.ErrInsufficientFunds.Error(), &outcome)
				}
			}

			for _, id := range sortedIDs {
				acct := accts[id]
				if _, err := conn.ExecContext(ctx,
					`UPDATE accounts SET posted_debits = ?, posted_credits = ? WHERE tenant_id = ? AND account_id = ?`,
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
			entry, err := appendJournalEntryCoreSQLite(
				ctx, conn, c.tenantID, ledger.EntryTransfer,
				schedIdemKey, "", currency, legs, entryMeta,
			)
			if err != nil {
				if isUniqueViolation(err) {
					return errScheduleAlreadyPosted
				}
				return err
			}
			if _, err := conn.ExecContext(ctx,
				`INSERT INTO journal_entry_effective_dates (tenant_id, entry_seq, effective_ns) VALUES (?, ?, ?)`,
				c.tenantID, int64(entry.Seq), effNs,
			); err != nil {
				return err
			}
			if _, err := conn.ExecContext(ctx,
				`UPDATE scheduled_entries SET status = ?, posted_entry_id = ?, posted_entry_seq = ?, updated_ns = ?
				 WHERE tenant_id = ? AND schedule_id = ?`,
				ledger.ScheduleStatusPosted, entry.EntryID, int64(entry.Seq), entry.CommittedAt.UnixNano(), c.tenantID, c.scheduleID,
			); err != nil {
				return err
			}
			if err := appendOutboxEventSQLite(
				ctx, conn, c.tenantID, ledger.EventScheduledMaterialized, c.scheduleID,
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
		s.writeMu.Unlock()
		if errors.Is(err, errScheduleAlreadyPosted) {
			err = s.reconcileCollidedScheduleSQLite(ctx, c.tenantID, c.scheduleID)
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

func (s *Store) reconcileCollidedScheduleSQLite(ctx context.Context, tenantID, scheduleID string) error {
	schedIdemKey := ledger.ScheduleIdemPrefix + scheduleID
	schedEntryID := ledger.DeterministicID("jrn", tenantID, schedIdemKey)
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var status string
		err := conn.QueryRowContext(ctx,
			`SELECT status FROM scheduled_entries WHERE tenant_id = ? AND schedule_id = ?`,
			tenantID, scheduleID,
		).Scan(&status)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && status != ledger.ScheduleStatusPending) {
			return nil
		}
		if err != nil {
			return err
		}
		var existingEntryID string
		var existingSeq int64
		err = conn.QueryRowContext(ctx,
			`SELECT entry_id, seq FROM journal_entries
			 WHERE tenant_id = ? AND (idempotency_key = ? OR entry_id = ?)`,
			tenantID, schedIdemKey, schedEntryID,
		).Scan(&existingEntryID, &existingSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		nowNs := time.Now().UTC().UnixNano()
		_, err = conn.ExecContext(ctx,
			`UPDATE scheduled_entries SET status = ?, posted_entry_id = ?, posted_entry_seq = ?, updated_ns = ?
			 WHERE tenant_id = ? AND schedule_id = ?`,
			ledger.ScheduleStatusPosted, existingEntryID, existingSeq, nowNs, tenantID, scheduleID,
		)
		return err
	})
}

func markScheduleFailedSQLite(ctx context.Context, conn *sql.Conn, tenantID, scheduleID, reason string, outcome *string) error {
	nowNs := time.Now().UTC().UnixNano()
	if _, err := conn.ExecContext(ctx,
		`UPDATE scheduled_entries SET status = ?, failure_reason = ?, updated_ns = ? WHERE tenant_id = ? AND schedule_id = ?`,
		ledger.ScheduleStatusFailed, reason, nowNs, tenantID, scheduleID,
	); err != nil {
		return err
	}
	if err := appendOutboxEventSQLite(
		ctx, conn, tenantID, ledger.EventScheduledFailed, scheduleID,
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
	if existing, ok, err := checkIdempotentScheduleSQLite(ctx, s.db, tID, iKey, reqHash); err != nil || ok {
		return existing, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var result ledger.ScheduledEntry
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		result = ledger.ScheduledEntry{}
		if existing, ok, err := checkIdempotentScheduleSQLite(ctx, conn, tID, iKey, reqHash); err != nil || ok {
			result = existing
			return err
		}

		var origIdem, currency, legsJSON, metaJSON, status, postedID, failReason string
		var effNs, postedSeq, createdNs, updatedNs int64
		err := conn.QueryRowContext(ctx,
			`SELECT idempotency_key, currency, legs_json, metadata_json, effective_ns, status,
			        posted_entry_id, posted_entry_seq, failure_reason, created_ns, updated_ns
			 FROM scheduled_entries WHERE tenant_id = ? AND schedule_id = ?`,
			tID, sID,
		).Scan(&origIdem, &currency, &legsJSON, &metaJSON, &effNs, &status, &postedID, &postedSeq, &failReason, &createdNs, &updatedNs)
		if errors.Is(err, sql.ErrNoRows) {
			return ledger.ErrScheduleNotFound
		}
		if err != nil {
			return err
		}
		if status != ledger.ScheduleStatusPending {
			return ledger.ErrScheduleNotPending
		}

		nowNs := time.Now().UTC().UnixNano()
		if _, err := conn.ExecContext(ctx,
			`UPDATE scheduled_entries SET status = ?, updated_ns = ? WHERE tenant_id = ? AND schedule_id = ?`,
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
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
			 VALUES (?, ?, 'cancel_schedule', ?, ?, ?)`,
			tID, iKey, reqHash[:], string(respBytes), nowNs,
		); err != nil {
			return err
		}
		if err := appendOutboxEventSQLite(
			ctx, conn, tID, ledger.EventScheduledCanceled, sID,
			0, nowNs, res,
		); err != nil {
			return err
		}
		result = res
		return nil
	})
	return result, err
}
