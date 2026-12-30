package ledger

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"slices"
	"strings"
	"unicode"
)

const (
	MaxIdentifierLen = 128
	MaxMetadataBytes = 64 << 10
)

func ValidateIdentifier(val, field string) (string, error) {
	v := strings.TrimSpace(val)
	if v == "" || len(v) > MaxIdentifierLen {
		return "", fmt.Errorf("%w: %s must be 1..%d bytes", ErrInvalidInput, field, MaxIdentifierLen)
	}
	for _, r := range v {
		if r == unicode.ReplacementChar || unicode.IsControl(r) {
			return "", fmt.Errorf("%w: %s contains invalid control character", ErrInvalidInput, field)
		}
	}
	return v, nil
}

func ValidateCurrency(code string) (string, error) {
	c := strings.ToUpper(strings.TrimSpace(code))
	if len(c) < 3 || len(c) > 16 {
		return "", fmt.Errorf("%w: currency must be 3..16 characters", ErrInvalidInput)
	}
	for i := 0; i < len(c); i++ {
		ch := c[i]
		if !((ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_') {
			return "", fmt.Errorf("%w: invalid currency code %q", ErrInvalidInput, code)
		}
	}
	return c, nil
}

// NormalizeMetadataJSON validates and canonicalizes JSON metadata using UseNumber() so
// numeric tokens are never converted through IEEE-754 float64.
func NormalizeMetadataJSON(raw []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte("{}"), nil
	}
	if len(trimmed) > MaxMetadataBytes {
		return nil, fmt.Errorf("%w: metadata exceeds %d bytes", ErrInvalidInput, MaxMetadataBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("%w: malformed metadata JSON: %v", ErrInvalidInput, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing tokens in metadata JSON", ErrInvalidInput)
	}
	if parsed == nil {
		return []byte("{}"), nil
	}
	canonical, err := json.Marshal(parsed)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal metadata: %v", ErrInvalidInput, err)
	}
	return canonical, nil
}

// RejectReservedMetadataKeys rejects user-supplied metadata objects containing top-level keys
// reserved for ledger-managed cryptographic records.
func RejectReservedMetadataKeys(canonicalJSON []byte) error {
	trimmed := bytes.TrimSpace(canonicalJSON)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return fmt.Errorf("%w: malformed metadata JSON object: %v", ErrInvalidInput, err)
	}
	for _, reserved := range []string{"_fx", "_effective_at"} {
		if _, exists := obj[reserved]; exists {
			return fmt.Errorf("%w: metadata key %q is reserved", ErrInvalidInput, reserved)
		}
	}
	return nil
}

// ParseMetadataObject validates that raw JSON metadata is a JSON object (defaulting empty or
// null inputs to an empty object) using UseNumber so numeric values never pass through float64.
func ParseMetadataObject(raw []byte) (map[string]any, []byte, error) {
	canonical, err := NormalizeMetadataJSON(raw)
	if err != nil {
		return nil, nil, err
	}
	if len(canonical) == 0 || canonical[0] != '{' {
		return nil, nil, fmt.Errorf("%w: metadata must be a JSON object", ErrInvalidInput)
	}
	dec := json.NewDecoder(bytes.NewReader(canonical))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, nil, fmt.Errorf("%w: metadata must be a JSON object: %v", ErrInvalidInput, err)
	}
	if obj == nil {
		obj = map[string]any{}
	}
	return obj, canonical, nil
}

func ValidateCreateAccount(req CreateAccountReq) (CreateAccountReq, error) {
	var err error
	if req.TenantID, err = ValidateIdentifier(req.TenantID, "tenant_id"); err != nil {
		return CreateAccountReq{}, err
	}
	if req.AccountID, err = ValidateIdentifier(req.AccountID, "account_id"); err != nil {
		return CreateAccountReq{}, err
	}
	req.Name = strings.TrimSpace(req.Name)
	if len(req.Name) > 256 {
		return CreateAccountReq{}, fmt.Errorf("%w: name exceeds 256 bytes", ErrInvalidInput)
	}
	if req.Name == "" {
		req.Name = req.AccountID
	}
	if req.Currency, err = ValidateCurrency(req.Currency); err != nil {
		return CreateAccountReq{}, err
	}
	if !req.NormalSide.Valid() {
		return CreateAccountReq{}, fmt.Errorf("%w: invalid normal_side", ErrInvalidInput)
	}
	return req, nil
}

// ValidatePostCommand enforces >= 2 legs, strictly positive minor-unit amounts, overflow-checked
// sum(debits) == sum(credits), and returns accumulated [debitDelta, creditDelta] per account_id.
func ValidatePostCommand(cmd PostCommand) (PostCommand, map[string][2]int64, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return PostCommand{}, nil, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return PostCommand{}, nil, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return PostCommand{}, nil, err
	}
	if cmd.Currency, err = ValidateCurrency(cmd.Currency); err != nil {
		return PostCommand{}, nil, err
	}
	if cmd.MetadataJSON, err = NormalizeMetadataJSON(cmd.MetadataJSON); err != nil {
		return PostCommand{}, nil, err
	}
	if err := RejectReservedMetadataKeys(cmd.MetadataJSON); err != nil {
		return PostCommand{}, nil, err
	}
	if cmd.EffectiveAt != nil {
		eff, err := ValidateEffectiveAt(*cmd.EffectiveAt)
		if err != nil {
			return PostCommand{}, nil, err
		}
		if _, _, err := ParseMetadataObject(cmd.MetadataJSON); err != nil {
			return PostCommand{}, nil, err
		}
		cmd.EffectiveAt = &eff
	}
	if len(cmd.Legs) < 2 {
		return PostCommand{}, nil, ErrUnbalancedEntry
	}

	var sumDebits, sumCredits int64
	deltas := make(map[string][2]int64, len(cmd.Legs))
	normalizedLegs := make([]Leg, len(cmd.Legs))

	for i, leg := range cmd.Legs {
		acctID, err := ValidateIdentifier(leg.AccountID, "leg.account_id")
		if err != nil {
			return PostCommand{}, nil, err
		}
		if !leg.Direction.Valid() {
			return PostCommand{}, nil, fmt.Errorf("%w: invalid leg direction", ErrInvalidInput)
		}
		if leg.AmountMinor <= 0 {
			return PostCommand{}, nil, ErrInvalidAmount
		}
		pair := deltas[acctID]
		if leg.Direction == Debit {
			if sumDebits, err = CheckedAddInt64(sumDebits, leg.AmountMinor); err != nil {
				return PostCommand{}, nil, err
			}
			if pair[0], err = CheckedAddInt64(pair[0], leg.AmountMinor); err != nil {
				return PostCommand{}, nil, err
			}
		} else {
			if sumCredits, err = CheckedAddInt64(sumCredits, leg.AmountMinor); err != nil {
				return PostCommand{}, nil, err
			}
			if pair[1], err = CheckedAddInt64(pair[1], leg.AmountMinor); err != nil {
				return PostCommand{}, nil, err
			}
		}
		deltas[acctID] = pair
		normalizedLegs[i] = Leg{AccountID: acctID, Direction: leg.Direction, AmountMinor: leg.AmountMinor}
	}

	if sumDebits != sumCredits {
		return PostCommand{}, nil, ErrUnbalancedEntry
	}
	cmd.Legs = normalizedLegs
	return cmd, deltas, nil
}

// CanonicalUniqueAccountIDs deduplicates and sorts account IDs in strict ascending byte order.
func CanonicalUniqueAccountIDs(ids []string) []string {
	out := make([]string, len(ids))
	copy(out, ids)
	slices.Sort(out)
	return slices.Compact(out)
}

func WriteLenPrefixedBytes(h hash.Hash, b []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(b)
}

func WriteLenPrefixedString(h hash.Hash, s string) {
	WriteLenPrefixedBytes(h, []byte(s))
}

func ComputeTransferRequestHash(cmd PostCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "post_transfer:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	WriteLenPrefixedString(h, cmd.Currency)
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(cmd.Legs)))
	_, _ = h.Write(countBuf[:])
	var amtBuf [8]byte
	for _, leg := range cmd.Legs {
		WriteLenPrefixedString(h, leg.AccountID)
		_, _ = h.Write([]byte{byte(leg.Direction)})
		binary.BigEndian.PutUint64(amtBuf[:], uint64(leg.AmountMinor))
		_, _ = h.Write(amtBuf[:])
	}
	WriteLenPrefixedBytes(h, cmd.MetadataJSON)
	if cmd.EffectiveAt != nil {
		_, _ = h.Write([]byte{1})
		var effBuf [8]byte
		binary.BigEndian.PutUint64(effBuf[:], uint64(cmd.EffectiveAt.UTC().UnixNano()))
		_, _ = h.Write(effBuf[:])
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func DeterministicID(prefix, tenantID, idemKey string) string {
	h := sha256.New()
	WriteLenPrefixedString(h, prefix)
	WriteLenPrefixedString(h, tenantID)
	WriteLenPrefixedString(h, idemKey)
	sum := h.Sum(nil)
	return prefix + "_" + hex.EncodeToString(sum[:12])
}
