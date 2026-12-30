package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	EventAccountCreated        = "account_created"
	EventTransferPosted        = "transfer_posted"
	EventHoldPlaced            = "hold_placed"
	EventHoldCaptured          = "hold_captured"
	EventHoldVoided            = "hold_voided"
	EventHoldExpired           = "hold_expired"
	EventFXConverted           = "fx_converted"
	EventBatchPosted           = "batch_posted"
	EventScheduledCreated      = "scheduled_created"
	EventScheduledMaterialized = "scheduled_materialized"
	EventScheduledFailed       = "scheduled_failed"
	EventScheduledCanceled     = "scheduled_canceled"

	DefaultOutboxReadLimit = 100
	MaxOutboxReadLimit     = 1000
)

var validOutboxEventTypes = []string{
	EventAccountCreated,
	EventTransferPosted,
	EventHoldPlaced,
	EventHoldCaptured,
	EventHoldVoided,
	EventHoldExpired,
	EventFXConverted,
	EventBatchPosted,
	EventScheduledCreated,
	EventScheduledMaterialized,
	EventScheduledFailed,
	EventScheduledCanceled,
}

func IsValidOutboxEventType(et string) bool {
	return slices.Contains(validOutboxEventTypes, et)
}

type OutboxEvent struct {
	EventID       string          `json:"event_id"`
	TenantID      string          `json:"tenant_id"`
	EventSeq      uint64          `json:"event_seq"`
	EventType     string          `json:"event_type"`
	ResourceID    string          `json:"resource_id"`
	JournalSeq    uint64          `json:"journal_seq"`
	PayloadJSON   json.RawMessage `json:"payload"`
	PrevEventHash string          `json:"prev_event_hash"`
	EventHash     string          `json:"event_hash"`
	CommittedAt   time.Time       `json:"committed_at"`
}

// OutboxEventRow represents a persisted outbox_events row streamed into ChainAuditor.
type OutboxEventRow struct {
	EventSeq      uint64
	EventID       string
	EventType     string
	ResourceID    string
	JournalSeq    uint64
	PayloadJSON   []byte
	PrevEventHash []byte
	EventHash     []byte
	CommittedNs   int64
}

type OutboxReadRequest struct {
	TenantID   string   `json:"tenant_id"`
	AfterSeq   uint64   `json:"after_seq,omitempty"`
	ConsumerID string   `json:"consumer_id,omitempty"`
	EventTypes []string `json:"event_types,omitempty"`
	Limit      int      `json:"limit,omitempty"`
}

type OutboxPage struct {
	TenantID     string        `json:"tenant_id"`
	Events       []OutboxEvent `json:"events"`
	NextSeq      uint64        `json:"next_seq"`
	HeadEventSeq uint64        `json:"head_event_seq"`
	HasMore      bool          `json:"has_more"`
}

type OutboxCheckpoint struct {
	TenantID     string    `json:"tenant_id"`
	ConsumerID   string    `json:"consumer_id"`
	LastAckedSeq uint64    `json:"last_acked_seq"`
	HeadEventSeq uint64    `json:"head_event_seq"`
	Lag          uint64    `json:"lag"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// OutboxEngine defines deterministic gap-free outbox polling and consumer checkpoint acks.
type OutboxEngine interface {
	ReadOutbox(ctx context.Context, req OutboxReadRequest) (OutboxPage, error)
	AckOutbox(ctx context.Context, tenantID, consumerID string, ackSeq uint64) (OutboxCheckpoint, error)
}

// ComputeOutboxEventHash computes the length-prefixed SHA-256 hash-chain link for an outbox event.
func ComputeOutboxEventHash(
	eventSeq uint64,
	prevHash [32]byte,
	eventID, tenantID, eventType, resourceID string,
	journalSeq uint64,
	committedNs int64,
	payloadJSON []byte,
) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "outbox_event:v1")
	var buf8 [8]byte
	binary.BigEndian.PutUint64(buf8[:], eventSeq)
	_, _ = h.Write(buf8[:])
	_, _ = h.Write(prevHash[:])
	WriteLenPrefixedString(h, eventID)
	WriteLenPrefixedString(h, tenantID)
	WriteLenPrefixedString(h, eventType)
	WriteLenPrefixedString(h, resourceID)
	binary.BigEndian.PutUint64(buf8[:], journalSeq)
	_, _ = h.Write(buf8[:])
	binary.BigEndian.PutUint64(buf8[:], uint64(committedNs))
	_, _ = h.Write(buf8[:])
	WriteLenPrefixedBytes(h, payloadJSON)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func ValidateOutboxReadRequest(req OutboxReadRequest) (OutboxReadRequest, error) {
	var err error
	if req.TenantID, err = ValidateIdentifier(req.TenantID, "tenant_id"); err != nil {
		return OutboxReadRequest{}, err
	}
	req.ConsumerID = strings.TrimSpace(req.ConsumerID)
	if req.ConsumerID != "" {
		if req.ConsumerID, err = ValidateIdentifier(req.ConsumerID, "consumer_id"); err != nil {
			return OutboxReadRequest{}, err
		}
	}
	if len(req.EventTypes) > 0 {
		clean := make([]string, 0, len(req.EventTypes))
		for _, et := range req.EventTypes {
			t := strings.TrimSpace(et)
			if t == "" {
				continue
			}
			if !IsValidOutboxEventType(t) {
				return OutboxReadRequest{}, fmt.Errorf("%w: unknown outbox event_type %q", ErrInvalidInput, t)
			}
			clean = append(clean, t)
		}
		slices.Sort(clean)
		req.EventTypes = slices.Compact(clean)
	}
	if req.Limit <= 0 {
		req.Limit = DefaultOutboxReadLimit
	} else if req.Limit > MaxOutboxReadLimit {
		req.Limit = MaxOutboxReadLimit
	}
	return req, nil
}
