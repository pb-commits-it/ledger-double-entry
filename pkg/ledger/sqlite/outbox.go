package sqlite

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.OutboxEngine = (*Store)(nil)

func appendOutboxEventSQLite(
	ctx context.Context,
	conn *sql.Conn,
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
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO tenant_outbox_heads (tenant_id, last_event_seq, last_event_hash)
		 VALUES (?, 0, ?)
		 ON CONFLICT(tenant_id) DO NOTHING`,
		tenantID, zeroHash,
	); err != nil {
		return err
	}
	var lastEventSeq int64
	var prevHashBytes []byte
	if err := conn.QueryRowContext(ctx,
		`SELECT last_event_seq, last_event_hash FROM tenant_outbox_heads WHERE tenant_id = ?`,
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

	if _, err := conn.ExecContext(ctx,
		`INSERT INTO outbox_events (
			tenant_id, event_seq, event_id, event_type, resource_id,
			journal_seq, payload_json, prev_event_hash, event_hash, committed_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tenantID, nextSeqI64, eventID, eventType, resourceID,
		int64(journalSeq), string(payloadBytes), prevArr[:], eventHash[:], committedNs,
	); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx,
		`UPDATE tenant_outbox_heads SET last_event_seq = ?, last_event_hash = ? WHERE tenant_id = ?`,
		nextSeqI64, eventHash[:], tenantID,
	)
	return err
}

func (s *Store) ReadOutbox(ctx context.Context, req ledger.OutboxReadRequest) (ledger.OutboxPage, error) {
	validReq, err := ledger.ValidateOutboxReadRequest(req)
	if err != nil {
		return ledger.OutboxPage{}, err
	}

	roTx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ledger.OutboxPage{}, err
	}
	defer func() { _ = roTx.Rollback() }()

	var headSeqI64 int64
	err = roTx.QueryRowContext(ctx,
		`SELECT last_event_seq FROM tenant_outbox_heads WHERE tenant_id = ?`, validReq.TenantID,
	).Scan(&headSeqI64)
	if errors.Is(err, sql.ErrNoRows) {
		headSeqI64 = 0
	} else if err != nil {
		return ledger.OutboxPage{}, err
	}

	afterSeq := validReq.AfterSeq
	if afterSeq == 0 && validReq.ConsumerID != "" {
		var acked int64
		cErr := roTx.QueryRowContext(ctx,
			`SELECT last_acked_seq FROM outbox_consumers WHERE tenant_id = ? AND consumer_id = ?`,
			validReq.TenantID, validReq.ConsumerID,
		).Scan(&acked)
		if cErr != nil && !errors.Is(cErr, sql.ErrNoRows) {
			return ledger.OutboxPage{}, cErr
		}
		if cErr == nil && acked > 0 {
			afterSeq = uint64(acked)
		}
	}

	args := make([]any, 0, len(validReq.EventTypes)+3)
	args = append(args, validReq.TenantID, int64(afterSeq))
	query := `SELECT event_seq, event_id, event_type, resource_id, journal_seq, payload_json, prev_event_hash, event_hash, committed_ns
	          FROM outbox_events
	          WHERE tenant_id = ? AND event_seq > ?`
	if len(validReq.EventTypes) > 0 {
		ph := make([]string, len(validReq.EventTypes))
		for i, et := range validReq.EventTypes {
			ph[i] = "?"
			args = append(args, et)
		}
		query += ` AND event_type IN (` + strings.Join(ph, ",") + `)`
	}
	query += ` ORDER BY event_seq ASC LIMIT ?`
	args = append(args, validReq.Limit+1)

	rows, err := roTx.QueryContext(ctx, query, args...)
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
	_ = rows.Close()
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

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var cp ledger.OutboxCheckpoint
	err = s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		cp = ledger.OutboxCheckpoint{}
		var headSeqI64 int64
		hErr := conn.QueryRowContext(ctx,
			`SELECT last_event_seq FROM tenant_outbox_heads WHERE tenant_id = ?`, tID,
		).Scan(&headSeqI64)
		if errors.Is(hErr, sql.ErrNoRows) {
			headSeqI64 = 0
		} else if hErr != nil {
			return hErr
		}
		headSeq := uint64(headSeqI64)
		if ackSeq > headSeq {
			return ledger.ErrOutboxSeqOutOfRange
		}

		nowNs := time.Now().UTC().UnixNano()
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO outbox_consumers (tenant_id, consumer_id, last_acked_seq, updated_ns)
			 VALUES (?, ?, ?, ?)
			 ON CONFLICT(tenant_id, consumer_id) DO UPDATE
			 SET last_acked_seq = MAX(outbox_consumers.last_acked_seq, excluded.last_acked_seq),
			     updated_ns = excluded.updated_ns`,
			tID, cID, int64(ackSeq), nowNs,
		); err != nil {
			return err
		}
		var storedAck, storedUpdatedNs int64
		if err := conn.QueryRowContext(ctx,
			`SELECT last_acked_seq, updated_ns FROM outbox_consumers WHERE tenant_id = ? AND consumer_id = ?`,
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
