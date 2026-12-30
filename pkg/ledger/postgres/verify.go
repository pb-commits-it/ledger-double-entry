package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// VerifyIntegrity streams every journal entry and posting via a single LEFT JOIN query
// (never opening two simultaneous result sets on a pgx.Tx connection) inside a RepeatableRead
// read-only transaction to detect tampering or conservation drift.
func (s *Store) VerifyIntegrity(ctx context.Context, tenantID string) (ledger.AuditReceipt, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return ledger.AuditReceipt{}, err
	}

	roTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer func() { _ = roTx.Rollback(context.Background()) }()

	var headSeqI64 int64
	var headHashBytes []byte
	err = roTx.QueryRow(ctx,
		`SELECT last_seq, last_hash FROM tenant_heads WHERE tenant_id = $1`, tID,
	).Scan(&headSeqI64, &headHashBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		var zero [32]byte
		return ledger.NewChainAuditor(tID, 0, zero).Finalize()
	}
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var headHash [32]byte
	copy(headHash[:], headHashBytes)
	auditor := ledger.NewChainAuditor(tID, uint64(headSeqI64), headHash)

	var watermarkSeq int64 = 1
	wErr := roTx.QueryRow(ctx,
		`SELECT effective_date_enforced_from_seq FROM tenant_schema_watermarks WHERE tenant_id = $1`, tID,
	).Scan(&watermarkSeq)
	if wErr != nil && !errors.Is(wErr, pgx.ErrNoRows) {
		return ledger.AuditReceipt{}, wErr
	}
	if watermarkSeq < 1 {
		watermarkSeq = 1
	}
	auditor.SetEffectiveDateWatermark(uint64(watermarkSeq))

	jRows, err := roTx.Query(ctx,
		`SELECT e.seq, e.entry_id, e.entry_type, e.idempotency_key, e.hold_id,
		        e.currency, e.metadata_json, e.committed_ns, e.prev_hash, e.entry_hash,
		        p.account_id, p.direction, p.amount_minor
		 FROM journal_entries e
		 LEFT JOIN ledger_postings p
		   ON p.tenant_id = e.tenant_id AND p.entry_seq = e.seq
		 WHERE e.tenant_id = $1
		 ORDER BY e.seq ASC, p.leg_index ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}

	var (
		hasCur                                               bool
		curSeq                                               uint64
		curID, curType, curIdem, curHoldID, curCurr, curMeta string
		curNs                                                int64
		curPrev, curHash                                     []byte
		curLegs                                              []ledger.Leg
	)
	flushCur := func() error {
		if !hasCur {
			return nil
		}
		return auditor.FeedEntry(curSeq, curID, curType, curIdem, curHoldID, curCurr, curNs, []byte(curMeta), curPrev, curHash, curLegs)
	}

	var feedErr error
	for jRows.Next() {
		var seqI64, committedNs int64
		var entryID, entryType, idemKey, holdID, currency, metaJSON string
		var prevHash, entryHash []byte
		var pAcct sql.NullString
		var pDir, pAmt sql.NullInt64
		if sErr := jRows.Scan(
			&seqI64, &entryID, &entryType, &idemKey, &holdID,
			&currency, &metaJSON, &committedNs, &prevHash, &entryHash,
			&pAcct, &pDir, &pAmt,
		); sErr != nil {
			jRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		uSeq := uint64(seqI64)
		if !hasCur || uSeq != curSeq {
			if fErr := flushCur(); fErr != nil {
				feedErr = fErr
				break
			}
			hasCur = true
			curSeq = uSeq
			curID, curType, curIdem, curHoldID = entryID, entryType, idemKey, holdID
			curCurr, curMeta, curNs = currency, metaJSON, committedNs
			curPrev = append(curPrev[:0], prevHash...)
			curHash = append(curHash[:0], entryHash...)
			curLegs = curLegs[:0]
		}
		if pAcct.Valid {
			curLegs = append(curLegs, ledger.Leg{
				AccountID: pAcct.String, Direction: ledger.Side(pDir.Int64), AmountMinor: pAmt.Int64,
			})
		}
	}
	jRows.Close()
	if feedErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := jRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	if err := flushCur(); err != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}

	var orphanSeq int64
	if err := roTx.QueryRow(ctx,
		`SELECT COALESCE(MIN(p.entry_seq), 0)
		 FROM ledger_postings p
		 LEFT JOIN journal_entries e
		   ON e.tenant_id = p.tenant_id AND e.seq = p.entry_seq
		 WHERE p.tenant_id = $1 AND e.seq IS NULL`, tID,
	).Scan(&orphanSeq); err != nil {
		return ledger.AuditReceipt{}, err
	}
	if err := auditor.FinishEntryStream(orphanSeq > 0, uint64(orphanSeq)); err != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}

	fxRows, err := roTx.Query(ctx,
		`SELECT conversion_id, idempotency_key, source_entry_seq, dest_entry_seq,
		        source_account_id, source_clearing_account_id, fee_account_id,
		        dest_clearing_account_id, dest_account_id, rounding_account_id,
		        source_currency, dest_currency,
		        source_amount_minor, fee_minor, net_source_minor,
		        base_dest_minor, rounding_delta_minor, dest_amount_minor,
		        rate_num, rate_den, remainder_num, rounding_mode, committed_ns
		 FROM fx_conversions
		 WHERE tenant_id = $1
		 ORDER BY source_entry_seq ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var fxErr error
	for fxRows.Next() {
		var r ledger.FXConversionRow
		var srcSeq, dstSeq int64
		var mode string
		if sErr := fxRows.Scan(
			&r.ConversionID, &r.IdempotencyKey, &srcSeq, &dstSeq,
			&r.SourceAccountID, &r.SourceClearingAccountID, &r.FeeAccountID,
			&r.DestClearingAccountID, &r.DestAccountID, &r.RoundingAccountID,
			&r.SourceCurrency, &r.DestCurrency,
			&r.SourceAmountMinor, &r.FeeMinor, &r.NetSourceMinor,
			&r.BaseDestMinor, &r.RoundingDeltaMinor, &r.DestAmountMinor,
			&r.RateNum, &r.RateDen, &r.RemainderNum, &mode, &r.CommittedNs,
		); sErr != nil {
			fxRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		r.SourceEntrySeq = uint64(srcSeq)
		r.DestEntrySeq = uint64(dstSeq)
		r.RoundingMode = ledger.RoundingMode(mode)
		if fErr := auditor.FeedFXConversion(r); fErr != nil {
			fxErr = fErr
			break
		}
	}
	fxRows.Close()
	if fxErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := fxRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}

	effRows, err := roTx.Query(ctx,
		`SELECT entry_seq, effective_ns FROM journal_entry_effective_dates WHERE tenant_id = $1 ORDER BY entry_seq ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var effErr error
	for effRows.Next() {
		var seqI64, effNs int64
		if sErr := effRows.Scan(&seqI64, &effNs); sErr != nil {
			effRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		if fErr := auditor.FeedEffectiveDate(uint64(seqI64), effNs); fErr != nil {
			effErr = fErr
			break
		}
	}
	effRows.Close()
	if effErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := effRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}

	var obHeadSeqI64 int64
	var obHeadHashBytes []byte
	obErr := roTx.QueryRow(ctx,
		`SELECT last_event_seq, last_event_hash FROM tenant_outbox_heads WHERE tenant_id = $1`, tID,
	).Scan(&obHeadSeqI64, &obHeadHashBytes)
	if obErr != nil && !errors.Is(obErr, pgx.ErrNoRows) {
		return ledger.AuditReceipt{}, obErr
	}
	var obHeadHash [32]byte
	if obErr == nil {
		copy(obHeadHash[:], obHeadHashBytes)
	}
	auditor.SetOutboxHead(uint64(obHeadSeqI64), obHeadHash)

	obRows, err := roTx.Query(ctx,
		`SELECT event_seq, event_id, event_type, resource_id, journal_seq,
		        payload_json, prev_event_hash, event_hash, committed_ns
		 FROM outbox_events
		 WHERE tenant_id = $1
		 ORDER BY event_seq ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var obFeedErr error
	for obRows.Next() {
		var ev ledger.OutboxEventRow
		var evSeqI64, jSeqI64 int64
		var payloadStr string
		if sErr := obRows.Scan(
			&evSeqI64, &ev.EventID, &ev.EventType, &ev.ResourceID, &jSeqI64,
			&payloadStr, &ev.PrevEventHash, &ev.EventHash, &ev.CommittedNs,
		); sErr != nil {
			obRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		ev.EventSeq = uint64(evSeqI64)
		ev.JournalSeq = uint64(jSeqI64)
		ev.PayloadJSON = []byte(payloadStr)
		if fErr := auditor.FeedOutboxEvent(ev); fErr != nil {
			obFeedErr = fErr
			break
		}
	}
	obRows.Close()
	if obFeedErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := obRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	if err := auditor.FinishOutboxStream(); err != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}

	hRows, err := roTx.Query(ctx,
		`SELECT debit_account_id, credit_account_id, amount_minor FROM holds WHERE tenant_id = $1 AND status = $2`,
		tID, ledger.HoldStatusActive,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var holdErr error
	for hRows.Next() {
		var deb, cred string
		var amt int64
		if sErr := hRows.Scan(&deb, &cred, &amt); sErr != nil {
			hRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		if fErr := auditor.FeedActiveHold(deb, cred, amt); fErr != nil {
			holdErr = fErr
			break
		}
	}
	hRows.Close()
	if holdErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := hRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}

	aRows, err := roTx.Query(ctx,
		`SELECT account_id, currency, normal_side, enforce_non_negative,
		        posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts WHERE tenant_id = $1 ORDER BY account_id COLLATE "C" ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var acctErr error
	for aRows.Next() {
		var acctID, curr string
		var nSide ledger.NormalSide
		var nonNeg bool
		var pDeb, pCred, pendDeb, pendCred int64
		if sErr := aRows.Scan(&acctID, &curr, &nSide, &nonNeg, &pDeb, &pCred, &pendDeb, &pendCred); sErr != nil {
			aRows.Close()
			return ledger.AuditReceipt{}, sErr
		}
		if fErr := auditor.FeedAccount(acctID, curr, nSide, nonNeg, pDeb, pCred, pendDeb, pendCred); fErr != nil {
			acctErr = fErr
			break
		}
	}
	aRows.Close()
	if acctErr != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}
	if err := aRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	return auditor.Finalize()
}
