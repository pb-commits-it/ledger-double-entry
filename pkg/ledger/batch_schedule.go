package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"
)

const (
	MaxBatchEntries = 100

	BatchIdemPrefix    = "_sys_batch:"
	ScheduleIdemPrefix = "_sys_sched:"

	ScheduleStatusPending  = "pending"
	ScheduleStatusPosted   = "posted"
	ScheduleStatusFailed   = "failed"
	ScheduleStatusCanceled = "canceled"
)

var (
	MinEffectiveTime = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	MaxEffectiveTime = time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC)
)

// ValidateEffectiveAt checks that an effective timestamp lies within [1970-01-01Z, 2200-01-01Z]
// so UnixNano conversions never wrap int64.
func ValidateEffectiveAt(ts time.Time) (time.Time, error) {
	if ts.IsZero() {
		return time.Time{}, fmt.Errorf("%w: effective_at must be non-zero", ErrInvalidInput)
	}
	utc := ts.UTC()
	if utc.Before(MinEffectiveTime) || utc.After(MaxEffectiveTime) {
		return time.Time{}, fmt.Errorf("%w: effective_at must be between %s and %s", ErrInvalidInput, MinEffectiveTime.Format(time.RFC3339), MaxEffectiveTime.Format(time.RFC3339))
	}
	return utc, nil
}

// EmbedEffectiveAtMetadata injects the reserved "_effective_at" RFC3339Nano timestamp into
// canonical JSON object metadata prior to entry hash computation.
func EmbedEffectiveAtMetadata(userMetaJSON []byte, effectiveAt time.Time) ([]byte, error) {
	eff, err := ValidateEffectiveAt(effectiveAt)
	if err != nil {
		return nil, err
	}
	obj, _, err := ParseMetadataObject(userMetaJSON)
	if err != nil {
		return nil, err
	}
	obj["_effective_at"] = eff.Format(time.RFC3339Nano)
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal effective_at metadata: %v", ErrInvalidInput, err)
	}
	return out, nil
}

// ParseEffectiveAtMetadata extracts and validates the reserved "_effective_at" timestamp from
// journal entry metadata JSON.
func ParseEffectiveAtMetadata(metadataJSON []byte) (int64, bool, error) {
	trimmed := bytes.TrimSpace(metadataJSON)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0, false, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil {
		return 0, false, err
	}
	raw, ok := top["_effective_at"]
	if !ok {
		return 0, false, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, true, fmt.Errorf("_effective_at must be RFC3339Nano string: %w", err)
	}
	parsed, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, true, fmt.Errorf("invalid _effective_at timestamp %q: %w", s, err)
	}
	utc, err := ValidateEffectiveAt(parsed)
	if err != nil {
		return 0, true, err
	}
	return utc.UnixNano(), true, nil
}

// HasTopLevelMetadataKey reports whether canonical JSON object metadata contains key.
func HasTopLevelMetadataKey(metadataJSON []byte, key string) bool {
	trimmed := bytes.TrimSpace(metadataJSON)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil {
		return false
	}
	_, ok := top[key]
	return ok
}

type BatchEntrySpec struct {
	Currency     string     `json:"currency"`
	Legs         []Leg      `json:"legs"`
	MetadataJSON []byte     `json:"metadata,omitempty"`
	EffectiveAt  *time.Time `json:"effective_at,omitempty"`
}

type BatchCommand struct {
	TenantID       string           `json:"tenant_id"`
	IdempotencyKey string           `json:"idempotency_key"`
	Entries        []BatchEntrySpec `json:"entries"`
}

type BatchResult struct {
	BatchID        string         `json:"batch_id"`
	TenantID       string         `json:"tenant_id"`
	IdempotencyKey string         `json:"idempotency_key"`
	Entries        []JournalEntry `json:"entries"`
	CommittedAt    time.Time      `json:"committed_at"`
	Replayed       bool           `json:"replayed"`
}

// BatchEngine defines atomic multi-entry journal batch commits.
type BatchEngine interface {
	PostBatch(ctx context.Context, cmd BatchCommand) (BatchResult, error)
}

type ScheduledEntryCommand struct {
	TenantID       string    `json:"tenant_id"`
	ScheduleID     string    `json:"schedule_id,omitempty"`
	IdempotencyKey string    `json:"idempotency_key"`
	Currency       string    `json:"currency"`
	Legs           []Leg     `json:"legs"`
	EffectiveAt    time.Time `json:"effective_at"`
	MetadataJSON   []byte    `json:"metadata,omitempty"`
}

type ScheduledEntry struct {
	ScheduleID     string          `json:"schedule_id"`
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Currency       string          `json:"currency"`
	Legs           []Leg           `json:"legs"`
	MetadataJSON   json.RawMessage `json:"metadata,omitempty"`
	EffectiveAt    time.Time       `json:"effective_at"`
	Status         string          `json:"status"`
	PostedEntryID  string          `json:"posted_entry_id,omitempty"`
	PostedEntrySeq uint64          `json:"posted_entry_seq,omitempty"`
	FailureReason  string          `json:"failure_reason,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	Replayed       bool            `json:"replayed"`
}

type MaterializeResult struct {
	Posted int `json:"posted"`
	Failed int `json:"failed"`
}

// ScheduleEngine defines durable future-dated scheduled journal entry lifecycle operations.
type ScheduleEngine interface {
	ScheduleEntry(ctx context.Context, cmd ScheduledEntryCommand) (ScheduledEntry, error)
	MaterializeScheduledEntries(ctx context.Context, tenantID string, asOf time.Time, limit int) (MaterializeResult, error)
	CancelScheduledEntry(ctx context.Context, tenantID, scheduleID, idemKey string) (ScheduledEntry, error)
}

func validateBalancedLegs(legs []Leg) ([]Leg, map[string][2]int64, error) {
	if len(legs) < 2 {
		return nil, nil, ErrUnbalancedEntry
	}
	var sumDebits, sumCredits int64
	deltas := make(map[string][2]int64, len(legs))
	normalized := make([]Leg, len(legs))
	for i, leg := range legs {
		acctID, err := ValidateIdentifier(leg.AccountID, "leg.account_id")
		if err != nil {
			return nil, nil, err
		}
		if !leg.Direction.Valid() {
			return nil, nil, fmt.Errorf("%w: invalid leg direction", ErrInvalidInput)
		}
		if leg.AmountMinor <= 0 {
			return nil, nil, ErrInvalidAmount
		}
		pair := deltas[acctID]
		if leg.Direction == Debit {
			if sumDebits, err = CheckedAddInt64(sumDebits, leg.AmountMinor); err != nil {
				return nil, nil, err
			}
			if pair[0], err = CheckedAddInt64(pair[0], leg.AmountMinor); err != nil {
				return nil, nil, err
			}
		} else {
			if sumCredits, err = CheckedAddInt64(sumCredits, leg.AmountMinor); err != nil {
				return nil, nil, err
			}
			if pair[1], err = CheckedAddInt64(pair[1], leg.AmountMinor); err != nil {
				return nil, nil, err
			}
		}
		deltas[acctID] = pair
		normalized[i] = Leg{AccountID: acctID, Direction: leg.Direction, AmountMinor: leg.AmountMinor}
	}
	if sumDebits != sumCredits {
		return nil, nil, ErrUnbalancedEntry
	}
	return normalized, deltas, nil
}

// ValidateBatchCommand validates a multi-entry batch and returns normalized entries,
// per-entry account deltas, and the canonical sorted unique list of all touched account IDs.
func ValidateBatchCommand(cmd BatchCommand) (BatchCommand, []map[string][2]int64, []string, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return BatchCommand{}, nil, nil, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return BatchCommand{}, nil, nil, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return BatchCommand{}, nil, nil, err
	}
	if len(cmd.Entries) < 1 || len(cmd.Entries) > MaxBatchEntries {
		return BatchCommand{}, nil, nil, fmt.Errorf("%w: batch must contain between 1 and %d entries", ErrInvalidInput, MaxBatchEntries)
	}

	normEntries := make([]BatchEntrySpec, len(cmd.Entries))
	perEntryDeltas := make([]map[string][2]int64, len(cmd.Entries))
	var allIDs []string

	for i, spec := range cmd.Entries {
		if spec.Currency, err = ValidateCurrency(spec.Currency); err != nil {
			return BatchCommand{}, nil, nil, err
		}
		if spec.MetadataJSON, err = NormalizeMetadataJSON(spec.MetadataJSON); err != nil {
			return BatchCommand{}, nil, nil, err
		}
		if err := RejectReservedMetadataKeys(spec.MetadataJSON); err != nil {
			return BatchCommand{}, nil, nil, err
		}
		if spec.EffectiveAt != nil {
			eff, err := ValidateEffectiveAt(*spec.EffectiveAt)
			if err != nil {
				return BatchCommand{}, nil, nil, err
			}
			if _, _, err := ParseMetadataObject(spec.MetadataJSON); err != nil {
				return BatchCommand{}, nil, nil, err
			}
			spec.EffectiveAt = &eff
		}
		legs, deltas, err := validateBalancedLegs(spec.Legs)
		if err != nil {
			return BatchCommand{}, nil, nil, err
		}
		spec.Legs = legs
		normEntries[i] = spec
		perEntryDeltas[i] = deltas
		for acctID := range deltas {
			allIDs = append(allIDs, acctID)
		}
	}

	cmd.Entries = normEntries
	return cmd, perEntryDeltas, CanonicalUniqueAccountIDs(allIDs), nil
}

func ComputeBatchRequestHash(cmd BatchCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "post_batch:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(cmd.Entries)))
	_, _ = h.Write(countBuf[:])
	var buf8 [8]byte
	for _, entry := range cmd.Entries {
		WriteLenPrefixedString(h, entry.Currency)
		binary.BigEndian.PutUint32(countBuf[:], uint32(len(entry.Legs)))
		_, _ = h.Write(countBuf[:])
		for _, leg := range entry.Legs {
			WriteLenPrefixedString(h, leg.AccountID)
			_, _ = h.Write([]byte{byte(leg.Direction)})
			binary.BigEndian.PutUint64(buf8[:], uint64(leg.AmountMinor))
			_, _ = h.Write(buf8[:])
		}
		WriteLenPrefixedBytes(h, entry.MetadataJSON)
		if entry.EffectiveAt != nil {
			_, _ = h.Write([]byte{1})
			binary.BigEndian.PutUint64(buf8[:], uint64(entry.EffectiveAt.UTC().UnixNano()))
			_, _ = h.Write(buf8[:])
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func ValidateScheduledEntryCommand(cmd ScheduledEntryCommand) (ScheduledEntryCommand, []string, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if cmd.ScheduleID == "" {
		cmd.ScheduleID = DeterministicID("sch", cmd.TenantID, cmd.IdempotencyKey)
	} else if cmd.ScheduleID, err = ValidateIdentifier(cmd.ScheduleID, "schedule_id"); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if cmd.Currency, err = ValidateCurrency(cmd.Currency); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if cmd.EffectiveAt, err = ValidateEffectiveAt(cmd.EffectiveAt); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	_, canonicalMeta, err := ParseMetadataObject(cmd.MetadataJSON)
	if err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	if err := RejectReservedMetadataKeys(canonicalMeta); err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	cmd.MetadataJSON = canonicalMeta

	legs, deltas, err := validateBalancedLegs(cmd.Legs)
	if err != nil {
		return ScheduledEntryCommand{}, nil, err
	}
	cmd.Legs = legs
	ids := make([]string, 0, len(deltas))
	for id := range deltas {
		ids = append(ids, id)
	}
	return cmd, CanonicalUniqueAccountIDs(ids), nil
}

func ComputeScheduleRequestHash(cmd ScheduledEntryCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "schedule_entry:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	WriteLenPrefixedString(h, cmd.ScheduleID)
	WriteLenPrefixedString(h, cmd.Currency)
	var buf8 [8]byte
	binary.BigEndian.PutUint64(buf8[:], uint64(cmd.EffectiveAt.UTC().UnixNano()))
	_, _ = h.Write(buf8[:])
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(cmd.Legs)))
	_, _ = h.Write(countBuf[:])
	for _, leg := range cmd.Legs {
		WriteLenPrefixedString(h, leg.AccountID)
		_, _ = h.Write([]byte{byte(leg.Direction)})
		binary.BigEndian.PutUint64(buf8[:], uint64(leg.AmountMinor))
		_, _ = h.Write(buf8[:])
	}
	WriteLenPrefixedBytes(h, cmd.MetadataJSON)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func ValidateCancelScheduleInputs(tenantID, scheduleID, idemKey string) (string, string, string, [32]byte, error) {
	tID, err := ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return "", "", "", [32]byte{}, err
	}
	sID, err := ValidateIdentifier(scheduleID, "schedule_id")
	if err != nil {
		return "", "", "", [32]byte{}, err
	}
	iKey, err := ValidateIdentifier(idemKey, "idempotency_key")
	if err != nil {
		return "", "", "", [32]byte{}, err
	}
	if err := rejectReservedIdemPrefix(iKey); err != nil {
		return "", "", "", [32]byte{}, err
	}
	return tID, sID, iKey, ComputeCancelScheduleHash(tID, sID), nil
}

func ComputeCancelScheduleHash(tenantID, scheduleID string) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "cancel_schedule:v1")
	WriteLenPrefixedString(h, tenantID)
	WriteLenPrefixedString(h, scheduleID)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}
