package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func checkIdempotentJournal(ctx context.Context, q rowQuerier, tenantID, idemKey string, reqHash [32]byte) (ledger.JournalEntry, bool, error) {
	var storedHash []byte
	var respJSON string
	err := q.QueryRowContext(ctx,
		`SELECT request_hash, response_json FROM idempotency_keys WHERE tenant_id = ? AND idem_key = ?`,
		tenantID, idemKey,
	).Scan(&storedHash, &respJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return ledger.JournalEntry{}, false, nil
	}
	if err != nil {
		return ledger.JournalEntry{}, false, err
	}
	if !bytes.Equal(storedHash, reqHash[:]) {
		return ledger.JournalEntry{}, false, ledger.ErrIdempotencyConflict
	}
	var entry ledger.JournalEntry
	if err := json.Unmarshal([]byte(respJSON), &entry); err != nil {
		return ledger.JournalEntry{}, false, err
	}
	entry.Replayed = true
	return entry, true, nil
}

func appendJournalEntryCoreSQLite(
	ctx context.Context,
	conn *sql.Conn,
	tenantID, entryType, idemKey, holdID, currency string,
	legs []ledger.Leg,
	metadataJSON []byte,
) (ledger.JournalEntry, error) {
	var lastSeq int64
	var prevHashBytes []byte
	if err := conn.QueryRowContext(ctx,
		`SELECT last_seq, last_hash FROM tenant_heads WHERE tenant_id = ?`, tenantID,
	).Scan(&lastSeq, &prevHashBytes); err != nil {
		return ledger.JournalEntry{}, err
	}
	seqI64, err := ledger.CheckedAddInt64(lastSeq, 1)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	nextSeq := uint64(seqI64)
	nowNs := time.Now().UTC().UnixNano()
	if lastSeq > 0 {
		var prevCommittedNs int64
		if err := conn.QueryRowContext(ctx,
			`SELECT committed_ns FROM journal_entries WHERE tenant_id = ? AND seq = ?`,
			tenantID, lastSeq,
		).Scan(&prevCommittedNs); err != nil {
			return ledger.JournalEntry{}, err
		}
		if nowNs < prevCommittedNs {
			nowNs = prevCommittedNs
		}
	}
	entryID := ledger.DeterministicID("jrn", tenantID, idemKey)

	var prevArr [32]byte
	copy(prevArr[:], prevHashBytes)
	entryHash := ledger.ComputeEntryHash(nextSeq, prevArr, entryID, entryType, tenantID, idemKey, holdID, currency, nowNs, metadataJSON, legs)

	if _, err := conn.ExecContext(ctx,
		`INSERT INTO journal_entries (tenant_id, seq, entry_id, entry_type, idempotency_key, hold_id, currency, metadata_json, committed_ns, prev_hash, entry_hash)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tenantID, seqI64, entryID, entryType, idemKey, holdID, currency, string(metadataJSON), nowNs, prevArr[:], entryHash[:],
	); err != nil {
		return ledger.JournalEntry{}, err
	}

	for idx, leg := range legs {
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO ledger_postings (tenant_id, entry_seq, leg_index, entry_id, account_id, direction, amount_minor)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			tenantID, seqI64, idx, entryID, leg.AccountID, int(leg.Direction), leg.AmountMinor,
		); err != nil {
			return ledger.JournalEntry{}, err
		}
	}

	if _, err := conn.ExecContext(ctx,
		`UPDATE tenant_heads SET last_seq = ?, last_hash = ? WHERE tenant_id = ?`,
		seqI64, entryHash[:], tenantID,
	); err != nil {
		return ledger.JournalEntry{}, err
	}

	if legs == nil {
		legs = []ledger.Leg{}
	}
	return ledger.JournalEntry{
		EntryID:        entryID,
		TenantID:       tenantID,
		Seq:            nextSeq,
		EntryType:      entryType,
		IdempotencyKey: idemKey,
		HoldID:         holdID,
		Currency:       currency,
		Legs:           legs,
		MetadataJSON:   json.RawMessage(metadataJSON),
		PrevHash:       hex.EncodeToString(prevArr[:]),
		EntryHash:      hex.EncodeToString(entryHash[:]),
		CommittedAt:    time.Unix(0, nowNs).UTC(),
		Replayed:       false,
	}, nil
}

func appendJournalEntrySQLite(
	ctx context.Context,
	conn *sql.Conn,
	tenantID, entryType, idemKey, holdID, currency string,
	legs []ledger.Leg,
	metadataJSON []byte,
	reqHash [32]byte,
) (ledger.JournalEntry, error) {
	entry, err := appendJournalEntryCoreSQLite(ctx, conn, tenantID, entryType, idemKey, holdID, currency, legs, metadataJSON)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	respBytes, err := json.Marshal(entry)
	if err != nil {
		return ledger.JournalEntry{}, err
	}
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO idempotency_keys (tenant_id, idem_key, op_type, request_hash, response_json, created_ns)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		tenantID, idemKey, entryType, reqHash[:], string(respBytes), entry.CommittedAt.UnixNano(),
	); err != nil {
		return ledger.JournalEntry{}, err
	}
	return entry, nil
}
