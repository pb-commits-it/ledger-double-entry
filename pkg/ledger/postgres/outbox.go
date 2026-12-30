package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.OutboxEngine = (*Store)(nil)

// appendOutboxEventPG appends a gap-free hash-chained outbox event strictly at Level 4
// (tenant_outbox_heads FOR UPDATE) inside the committing transaction.
func appendOutboxEventPG(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, eventType, resourceID string,
	journalSeq uint64,
	committedNs int64,
	payload any,
) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	zeroHash := make([]byte, 32)
	if _, err := tx.Exec(ctx,
		`INSERT INTO tenant_outbox_heads (tenant_id, last_event_seq, last_event_hash)
		 VALUES ($1, 0, $2)
		 ON CONFLICT (tenant_id) DO NOTHING`,
		tenantID, zeroHash,
	); err != nil {
		return err
	}
	var lastEventSeq int64
	var prevHashBytes []byte
	if err := tx.QueryRow(ctx,
		`SELECT last_event_seq, last_event_hash FROM tenant_outbox_heads WHERE tenant_id = $1 FOR UPDATE`,
		tenantID,
	).Scan(&lastEventSeq, &prevHashBytes); err != nil {
		return err
	}
	nextSeqI64, err := ledger.CheckedAddInt64(lastEventSeq, 1)
	if err != nil {
		return err
	}
	nextSeq := uint64(nextSeqI64)
	eventID := ledger.DeterministicID("evt", tenantID, fmt.Sprintf("%d:%s:%s", nextSeq, eventType, resourceID))

	var prevArr [32]byte
	copy(prevArr[:], prevHashBytes)
	eventHash := ledger.ComputeOutboxEventHash(
		nextSeq, prevArr, eventID, tenantID, eventType, resourceID,
		journalSeq, committedNs, payloadBytes,
	)

	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (
			tenant_id, event_seq, event_id, event_type, resource_id,
			journal_seq, payload_json, prev_event_hash, event_hash, committed_ns
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		tenantID, nextSeqI64, eventID, eventType, resourceID,
		int64(journalSeq), string(payloadBytes), prevArr[:], eventHash[:], committedNs,
	); err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE tenant_outbox_heads SET last_event_seq = $1, last_event_hash = $2 WHERE tenant_id = $3`,
		nextSeqI64, eventHash[:], tenantID,
	)
	return err
}

func (s *Store) ReadOutbox(ctx context.Context, req ledger.OutboxReadRequest) (ledger.OutboxPage, error) {
	validReq, err := ledger.ValidateOutboxReadRequest(req)
	if err != nil {
		return ledger.OutboxPage{}, err
	}

	roTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return ledger.OutboxPage{}, err
	}
	defer func() { _ = roTx.Rollback(context.Background()) }()

	var headSeqI64 int64
	err = roTx.QueryRow(ctx,
		`SELECT last_event_seq FROM tenant_outbox_heads WHERE tenant_id = $1`, validReq.TenantID,
	).Scan(&headSeqI64)
	if errors.Is(err, pgx.ErrNoRows) {
		headSeqI64 = 0
	} else if err != nil {
		return ledger.OutboxPage{}, err
	}

	afterSeq := validReq.AfterSeq
	if afterSeq == 0 && validReq.ConsumerID != "" {
		var acked int64
		cErr := roTx.QueryRow(ctx,
			`SELECT last_acked_seq FROM outbox_consumers WHERE tenant_id = $1 AND consumer_id = $2`,
			validReq.TenantID, validReq.ConsumerID,
		).Scan(&acked)
		if cErr != nil && !errors.Is(cErr, pgx.ErrNoRows) {
			return ledger.OutboxPage{}, cErr
		}
		if cErr == nil && acked > 0 {
			afterSeq = uint64(acked)
		}
	}

	var rows pgx.Rows
	if len(validReq.EventTypes) > 0 {
		rows, err = roTx.Query(ctx,
			`SELECT event_seq, event_id, event_type, resource_id, journal_seq, payload_json, prev_event_hash, event_hash, committed_ns
			 FROM outbox_events
			 WHERE tenant_id = $1 AND event_seq > $2 AND event_type = ANY($3)
			 ORDER BY event_seq ASC
			 LIMIT $4`,
			validReq.TenantID, int64(afterSeq), validReq.EventTypes, validReq.Limit+1,
		)
	} else {
		rows, err = roTx.Query(ctx,
			`SELECT event_seq, event_id, event_type, resource_id, journal_seq, payload_json, prev_event_hash, event_hash, committed_ns
			 FROM outbox_events
			 WHERE tenant_id = $1 AND event_seq > $2
			 ORDER BY event_seq ASC
			 LIMIT $3`,
			validReq.TenantID, int64(afterSeq), validReq.Limit+1,
		)
	}
	if err != nil {
		return ledger.OutboxPage{}, err
	}
	events := make([]ledger.OutboxEvent, 0, validReq.Limit)
	var scanErr error
	for rows.Next() {
		var seqI64, jSeqI64, cNs int64
		var eventID, eventType, resID, payloadStr string
		var prevH, evH []byte
		if err := rows.Scan(&seqI64, &eventID, &eventType, &resID, &jSeqI64, &payloadStr, &prevH, &evH, &cNs); err != nil {
			scanErr = err
			break
		}
		events = append(events, ledger.OutboxEvent{
			EventID:       eventID,
			TenantID:      validReq.TenantID,
			EventSeq:      uint64(seqI64),
			EventType:     eventType,
			ResourceID:    resID,
			JournalSeq:    uint64(jSeqI64),
			PayloadJSON:   json.RawMessage(payloadStr),
			PrevEventHash: hex.EncodeToString(prevH),
			EventHash:     hex.EncodeToString(evH),
			CommittedAt:   time.Unix(0, cNs).UTC(),
		})
	}
	rows.Close()
	if scanErr != nil {
		return ledger.OutboxPage{}, scanErr
	}
	if err := rows.Err(); err != nil {
		return ledger.OutboxPage{}, err
	}

	hasMore := false
	if len(events) > validReq.Limit {
		hasMore = true
		events = events[:validReq.Limit]
	}
	nextSeq := afterSeq
	if len(events) > 0 {
		nextSeq = events[len(events)-1].EventSeq
	}

	return ledger.OutboxPage{
		TenantID:     validReq.TenantID,
		Events:       events,
		NextSeq:      nextSeq,
		HeadEventSeq: uint64(headSeqI64),
		HasMore:      hasMore,
	}, nil
}

func (s *Store) AckOutbox(ctx context.Context, tenantID, consumerID string, ackSeq uint64) (ledger.OutboxCheckpoint, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return ledger.OutboxCheckpoint{}, err
	}
	cID, err := ledger.ValidateIdentifier(consumerID, "consumer_id")
	if err != nil {
		return ledger.OutboxCheckpoint{}, err
	}

	var cp ledger.OutboxCheckpoint
	err = s.withRetryTx(ctx, func(tx pgx.Tx) error {
		cp = ledger.OutboxCheckpoint{}
		var headSeqI64 int64
		hErr := tx.QueryRow(ctx,
			`SELECT last_event_seq FROM tenant_outbox_heads WHERE tenant_id = $1`, tID,
		).Scan(&headSeqI64)
		if errors.Is(hErr, pgx.ErrNoRows) {
			headSeqI64 = 0
		} else if hErr != nil {
			return hErr
		}
		headSeq := uint64(headSeqI64)
		if ackSeq > headSeq {
			return ledger.ErrOutboxSeqOutOfRange
		}

		nowNs := time.Now().UTC().UnixNano()
		if _, err := tx.Exec(ctx,
			`INSERT INTO outbox_consumers (tenant_id, consumer_id, last_acked_seq, updated_ns)
			 VALUES ($1, $2, $3, $4)
			 ON CONFLICT (tenant_id, consumer_id) DO UPDATE
			 SET last_acked_seq = GREATEST(outbox_consumers.last_acked_seq, EXCLUDED.last_acked_seq),
			     updated_ns = EXCLUDED.updated_ns`,
			tID, cID, int64(ackSeq), nowNs,
		); err != nil {
			return err
		}
		var storedAck, storedUpdatedNs int64
		if err := tx.QueryRow(ctx,
			`SELECT last_acked_seq, updated_ns FROM outbox_consumers WHERE tenant_id = $1 AND consumer_id = $2`,
			tID, cID,
		).Scan(&storedAck, &storedUpdatedNs); err != nil {
			return err
		}
		lastAcked := uint64(storedAck)
		var lag uint64
		if headSeq > lastAcked {
			lag = headSeq - lastAcked
		}
		cp = ledger.OutboxCheckpoint{
			TenantID:     tID,
			ConsumerID:   cID,
			LastAckedSeq: lastAcked,
			HeadEventSeq: headSeq,
			Lag:          lag,
			UpdatedAt:    time.Unix(0, storedUpdatedNs).UTC(),
		}
		return nil
	})
	return cp, err
}
