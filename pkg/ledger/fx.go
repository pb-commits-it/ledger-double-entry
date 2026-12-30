package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"time"
)

// RoundingMode controls how positive rational remainders are rounded in FX conversions.
type RoundingMode string

const (
	RoundingFloor    RoundingMode = "floor"
	RoundingCeil     RoundingMode = "ceil"
	RoundingHalfEven RoundingMode = "half_even"

	FXSourceIdemPrefix = "_sys_fx_src:"
	FXDestIdemPrefix   = "_sys_fx_dst:"
)

func (m RoundingMode) Valid() bool {
	return m == RoundingFloor || m == RoundingCeil || m == RoundingHalfEven
}

type FXConvertCommand struct {
	TenantID                string       `json:"tenant_id"`
	IdempotencyKey          string       `json:"idempotency_key"`
	SourceAccountID         string       `json:"source_account_id"`
	SourceClearingAccountID string       `json:"source_clearing_account_id"`
	FeeAccountID            string       `json:"fee_account_id,omitempty"`
	DestClearingAccountID   string       `json:"dest_clearing_account_id"`
	DestAccountID           string       `json:"dest_account_id"`
	RoundingAccountID       string       `json:"rounding_account_id"`
	SourceCurrency          string       `json:"source_currency"`
	DestCurrency            string       `json:"dest_currency"`
	SourceAmountMinor       int64        `json:"source_amount_minor"`
	FeeMinor                int64        `json:"fee_minor"`
	RateNum                 int64        `json:"rate_num"`
	RateDen                 int64        `json:"rate_den"`
	RoundingMode            RoundingMode `json:"rounding_mode"`
	MetadataJSON            []byte       `json:"metadata,omitempty"`
}

type FXQuote struct {
	NetSourceMinor     int64        `json:"net_source_minor"`
	BaseDestMinor      int64        `json:"base_dest_minor"`
	RoundingDeltaMinor int64        `json:"rounding_delta_minor"`
	DestAmountMinor    int64        `json:"dest_amount_minor"`
	RateNum            int64        `json:"rate_num"`
	RateDen            int64        `json:"rate_den"`
	RemainderNum       int64        `json:"remainder_num"`
	RoundingMode       RoundingMode `json:"rounding_mode"`
}

type FXConversion struct {
	ConversionID            string       `json:"conversion_id"`
	TenantID                string       `json:"tenant_id"`
	IdempotencyKey          string       `json:"idempotency_key"`
	SourceAccountID         string       `json:"source_account_id"`
	SourceClearingAccountID string       `json:"source_clearing_account_id"`
	FeeAccountID            string       `json:"fee_account_id,omitempty"`
	DestClearingAccountID   string       `json:"dest_clearing_account_id"`
	DestAccountID           string       `json:"dest_account_id"`
	RoundingAccountID       string       `json:"rounding_account_id"`
	SourceCurrency          string       `json:"source_currency"`
	DestCurrency            string       `json:"dest_currency"`
	SourceAmountMinor       int64        `json:"source_amount_minor"`
	FeeMinor                int64        `json:"fee_minor"`
	NetSourceMinor          int64        `json:"net_source_minor"`
	BaseDestMinor           int64        `json:"base_dest_minor"`
	RoundingDeltaMinor      int64        `json:"rounding_delta_minor"`
	DestAmountMinor         int64        `json:"dest_amount_minor"`
	RateNum                 int64        `json:"rate_num"`
	RateDen                 int64        `json:"rate_den"`
	RemainderNum            int64        `json:"remainder_num"`
	RoundingMode            RoundingMode `json:"rounding_mode"`
	SourceEntry             JournalEntry `json:"source_entry"`
	DestEntry               JournalEntry `json:"dest_entry"`
	CommittedAt             time.Time    `json:"committed_at"`
	Replayed                bool         `json:"replayed"`
}

// FXConversionRow captures the persisted fx_conversions audit row fed into ChainAuditor.
type FXConversionRow struct {
	ConversionID            string
	IdempotencyKey          string
	SourceEntrySeq          uint64
	DestEntrySeq            uint64
	SourceAccountID         string
	SourceClearingAccountID string
	FeeAccountID            string
	DestClearingAccountID   string
	DestAccountID           string
	RoundingAccountID       string
	SourceCurrency          string
	DestCurrency            string
	SourceAmountMinor       int64
	FeeMinor                int64
	NetSourceMinor          int64
	BaseDestMinor           int64
	RoundingDeltaMinor      int64
	DestAmountMinor         int64
	RateNum                 int64
	RateDen                 int64
	RemainderNum            int64
	RoundingMode            RoundingMode
	CommittedNs             int64
}

// FXTerms holds the canonical conversion terms embedded inside journal entry metadata under "_fx".
type FXTerms struct {
	ConversionID            string       `json:"conversion_id"`
	Side                    string       `json:"side"`
	SourceAccountID         string       `json:"source_account_id"`
	SourceClearingAccountID string       `json:"source_clearing_account_id"`
	FeeAccountID            string       `json:"fee_account_id"`
	DestClearingAccountID   string       `json:"dest_clearing_account_id"`
	DestAccountID           string       `json:"dest_account_id"`
	RoundingAccountID       string       `json:"rounding_account_id"`
	SourceCurrency          string       `json:"source_currency"`
	DestCurrency            string       `json:"dest_currency"`
	SourceAmountMinor       int64        `json:"source_amount_minor"`
	FeeMinor                int64        `json:"fee_minor"`
	NetSourceMinor          int64        `json:"net_source_minor"`
	BaseDestMinor           int64        `json:"base_dest_minor"`
	RoundingDeltaMinor      int64        `json:"rounding_delta_minor"`
	DestAmountMinor         int64        `json:"dest_amount_minor"`
	RateNum                 int64        `json:"rate_num"`
	RateDen                 int64        `json:"rate_den"`
	RemainderNum            int64        `json:"remainder_num"`
	RoundingMode            RoundingMode `json:"rounding_mode"`
}

// FXEngine defines atomic dual-currency foreign-exchange conversion.
type FXEngine interface {
	ConvertFX(ctx context.Context, cmd FXConvertCommand) (FXConversion, error)
}

// ComputeFXQuote computes an exact rational FX quote using arbitrary-precision integers.
func ComputeFXQuote(netSourceMinor, rateNum, rateDen int64, mode RoundingMode) (FXQuote, error) {
	if netSourceMinor <= 0 {
		return FXQuote{}, ErrInvalidAmount
	}
	if rateNum <= 0 || rateDen <= 0 {
		return FXQuote{}, fmt.Errorf("%w: rate_num and rate_den must be strictly greater than zero", ErrInvalidInput)
	}
	if !mode.Valid() {
		return FXQuote{}, fmt.Errorf("%w: invalid rounding_mode %q", ErrInvalidInput, mode)
	}

	num := new(big.Int).Mul(big.NewInt(netSourceMinor), big.NewInt(rateNum))
	den := big.NewInt(rateDen)
	q, r := new(big.Int).QuoRem(num, den, new(big.Int))
	if !q.IsInt64() {
		return FXQuote{}, ErrAmountOverflow
	}
	baseDest := q.Int64()
	rem := r.Int64()

	var delta int64
	switch mode {
	case RoundingFloor:
		delta = 0
	case RoundingCeil:
		if rem > 0 {
			delta = 1
		}
	case RoundingHalfEven:
		twiceRem := new(big.Int).Lsh(r, 1)
		switch twiceRem.Cmp(den) {
		case 1:
			delta = 1
		case 0:
			if q.Bit(0) == 1 {
				delta = 1
			}
		}
	}

	destAmount, err := CheckedAddInt64(baseDest, delta)
	if err != nil {
		return FXQuote{}, err
	}
	if destAmount <= 0 {
		return FXQuote{}, ErrInvalidAmount
	}

	return FXQuote{
		NetSourceMinor:     netSourceMinor,
		BaseDestMinor:      baseDest,
		RoundingDeltaMinor: delta,
		DestAmountMinor:    destAmount,
		RateNum:            rateNum,
		RateDen:            rateDen,
		RemainderNum:       rem,
		RoundingMode:       mode,
	}, nil
}

// ValidateFXConvertCommand validates all fields, distinct accounts, reserved keys, and computes the exact quote.
func ValidateFXConvertCommand(cmd FXConvertCommand) (FXConvertCommand, FXQuote, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.SourceAccountID, err = ValidateIdentifier(cmd.SourceAccountID, "source_account_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.SourceClearingAccountID, err = ValidateIdentifier(cmd.SourceClearingAccountID, "source_clearing_account_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.DestClearingAccountID, err = ValidateIdentifier(cmd.DestClearingAccountID, "dest_clearing_account_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.DestAccountID, err = ValidateIdentifier(cmd.DestAccountID, "dest_account_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.RoundingAccountID, err = ValidateIdentifier(cmd.RoundingAccountID, "rounding_account_id"); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.SourceCurrency, err = ValidateCurrency(cmd.SourceCurrency); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.DestCurrency, err = ValidateCurrency(cmd.DestCurrency); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if cmd.SourceCurrency == cmd.DestCurrency {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: source_currency and dest_currency must differ", ErrInvalidInput)
	}
	if cmd.SourceAmountMinor <= 0 {
		return FXConvertCommand{}, FXQuote{}, ErrInvalidAmount
	}
	if cmd.FeeMinor < 0 || cmd.FeeMinor >= cmd.SourceAmountMinor {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: fee_minor must satisfy 0 <= fee_minor < source_amount_minor", ErrInvalidAmount)
	}

	cmd.FeeAccountID = strings.TrimSpace(cmd.FeeAccountID)
	if cmd.FeeMinor > 0 {
		if cmd.FeeAccountID, err = ValidateIdentifier(cmd.FeeAccountID, "fee_account_id"); err != nil {
			return FXConvertCommand{}, FXQuote{}, err
		}
	} else if cmd.FeeAccountID != "" {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: fee_account_id must be empty when fee_minor is 0", ErrInvalidInput)
	}

	if cmd.SourceAccountID == cmd.SourceClearingAccountID {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: source_account_id and source_clearing_account_id must differ", ErrInvalidInput)
	}
	if cmd.FeeAccountID != "" && (cmd.FeeAccountID == cmd.SourceAccountID || cmd.FeeAccountID == cmd.SourceClearingAccountID) {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: fee_account_id must differ from source accounts", ErrInvalidInput)
	}
	if cmd.DestClearingAccountID == cmd.DestAccountID ||
		cmd.DestClearingAccountID == cmd.RoundingAccountID ||
		cmd.DestAccountID == cmd.RoundingAccountID {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: destination accounts must be pairwise distinct", ErrInvalidInput)
	}

	cmd.RoundingMode = RoundingMode(strings.ToLower(strings.TrimSpace(string(cmd.RoundingMode))))
	if !cmd.RoundingMode.Valid() {
		return FXConvertCommand{}, FXQuote{}, fmt.Errorf("%w: invalid rounding_mode %q", ErrInvalidInput, cmd.RoundingMode)
	}

	_, canonicalMeta, err := ParseMetadataObject(cmd.MetadataJSON)
	if err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	if err := RejectReservedMetadataKeys(canonicalMeta); err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	cmd.MetadataJSON = canonicalMeta

	netSource := cmd.SourceAmountMinor - cmd.FeeMinor
	quote, err := ComputeFXQuote(netSource, cmd.RateNum, cmd.RateDen, cmd.RoundingMode)
	if err != nil {
		return FXConvertCommand{}, FXQuote{}, err
	}
	return cmd, quote, nil
}

// ComputeFXRequestHash computes the length-prefixed SHA-256 idempotency hash for an FX command.
func ComputeFXRequestHash(cmd FXConvertCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "fx_convert:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	WriteLenPrefixedString(h, cmd.SourceAccountID)
	WriteLenPrefixedString(h, cmd.SourceClearingAccountID)
	WriteLenPrefixedString(h, cmd.FeeAccountID)
	WriteLenPrefixedString(h, cmd.DestClearingAccountID)
	WriteLenPrefixedString(h, cmd.DestAccountID)
	WriteLenPrefixedString(h, cmd.RoundingAccountID)
	WriteLenPrefixedString(h, cmd.SourceCurrency)
	WriteLenPrefixedString(h, cmd.DestCurrency)
	WriteLenPrefixedString(h, string(cmd.RoundingMode))
	var buf [32]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(cmd.SourceAmountMinor))
	binary.BigEndian.PutUint64(buf[8:16], uint64(cmd.FeeMinor))
	binary.BigEndian.PutUint64(buf[16:24], uint64(cmd.RateNum))
	binary.BigEndian.PutUint64(buf[24:32], uint64(cmd.RateDen))
	_, _ = h.Write(buf[:])
	WriteLenPrefixedBytes(h, cmd.MetadataJSON)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// BuildFXLegs constructs the exact double-entry leg slices for the source and destination FX entries.
func BuildFXLegs(cmd FXConvertCommand, quote FXQuote) (srcLegs []Leg, dstLegs []Leg) {
	srcLegs = make([]Leg, 0, 3)
	srcLegs = append(srcLegs,
		Leg{AccountID: cmd.SourceAccountID, Direction: Debit, AmountMinor: cmd.SourceAmountMinor},
		Leg{AccountID: cmd.SourceClearingAccountID, Direction: Credit, AmountMinor: quote.NetSourceMinor},
	)
	if cmd.FeeMinor > 0 {
		srcLegs = append(srcLegs, Leg{AccountID: cmd.FeeAccountID, Direction: Credit, AmountMinor: cmd.FeeMinor})
	}

	dstLegs = make([]Leg, 0, 3)
	if quote.BaseDestMinor > 0 {
		dstLegs = append(dstLegs, Leg{AccountID: cmd.DestClearingAccountID, Direction: Debit, AmountMinor: quote.BaseDestMinor})
	}
	if quote.RoundingDeltaMinor > 0 {
		dstLegs = append(dstLegs, Leg{AccountID: cmd.RoundingAccountID, Direction: Debit, AmountMinor: quote.RoundingDeltaMinor})
	}
	dstLegs = append(dstLegs, Leg{AccountID: cmd.DestAccountID, Direction: Credit, AmountMinor: quote.DestAmountMinor})
	return srcLegs, dstLegs
}

// EmbedFXMetadata embeds the reserved "_fx" terms object into canonical user metadata JSON.
func EmbedFXMetadata(userMetaJSON []byte, terms FXTerms) ([]byte, error) {
	obj, _, err := ParseMetadataObject(userMetaJSON)
	if err != nil {
		return nil, err
	}
	obj["_fx"] = terms
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal fx metadata: %v", ErrInvalidInput, err)
	}
	return out, nil
}

// ParseFXMetadata extracts and strictly decodes the reserved "_fx" object from metadata JSON
// without passing integer fields through float64.
func ParseFXMetadata(metadataJSON []byte) (FXTerms, bool, error) {
	trimmed := bytes.TrimSpace(metadataJSON)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return FXTerms{}, false, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil {
		return FXTerms{}, false, err
	}
	rawFX, ok := top["_fx"]
	if !ok {
		return FXTerms{}, false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(rawFX))
	dec.UseNumber()
	var fields map[string]any
	if err := dec.Decode(&fields); err != nil {
		return FXTerms{}, true, fmt.Errorf("malformed _fx metadata object: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return FXTerms{}, true, fmt.Errorf("trailing tokens in _fx metadata object")
	}
	if fields == nil {
		return FXTerms{}, true, fmt.Errorf("null _fx metadata object")
	}

	const expectedKeys = 20
	if len(fields) != expectedKeys {
		return FXTerms{}, true, fmt.Errorf("_fx metadata field count=%d want=%d", len(fields), expectedKeys)
	}

	reqStr := func(k string) (string, error) {
		v, exists := fields[k]
		if !exists {
			return "", fmt.Errorf("missing _fx.%s", k)
		}
		s, ok := v.(string)
		if !ok {
			return "", fmt.Errorf("_fx.%s must be string", k)
		}
		return s, nil
	}
	reqI64 := func(k string) (int64, error) {
		v, exists := fields[k]
		if !exists {
			return 0, fmt.Errorf("missing _fx.%s", k)
		}
		n, ok := v.(json.Number)
		if !ok {
			return 0, fmt.Errorf("_fx.%s must be integer", k)
		}
		i, err := strconv.ParseInt(n.String(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("_fx.%s invalid int64: %w", k, err)
		}
		return i, nil
	}

	var t FXTerms
	var err error
	if t.ConversionID, err = reqStr("conversion_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.Side, err = reqStr("side"); err != nil {
		return FXTerms{}, true, err
	}
	if t.SourceAccountID, err = reqStr("source_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.SourceClearingAccountID, err = reqStr("source_clearing_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.FeeAccountID, err = reqStr("fee_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.DestClearingAccountID, err = reqStr("dest_clearing_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.DestAccountID, err = reqStr("dest_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.RoundingAccountID, err = reqStr("rounding_account_id"); err != nil {
		return FXTerms{}, true, err
	}
	if t.SourceCurrency, err = reqStr("source_currency"); err != nil {
		return FXTerms{}, true, err
	}
	if t.DestCurrency, err = reqStr("dest_currency"); err != nil {
		return FXTerms{}, true, err
	}
	var rm string
	if rm, err = reqStr("rounding_mode"); err != nil {
		return FXTerms{}, true, err
	}
	t.RoundingMode = RoundingMode(rm)

	if t.SourceAmountMinor, err = reqI64("source_amount_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.FeeMinor, err = reqI64("fee_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.NetSourceMinor, err = reqI64("net_source_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.BaseDestMinor, err = reqI64("base_dest_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.RoundingDeltaMinor, err = reqI64("rounding_delta_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.DestAmountMinor, err = reqI64("dest_amount_minor"); err != nil {
		return FXTerms{}, true, err
	}
	if t.RateNum, err = reqI64("rate_num"); err != nil {
		return FXTerms{}, true, err
	}
	if t.RateDen, err = reqI64("rate_den"); err != nil {
		return FXTerms{}, true, err
	}
	if t.RemainderNum, err = reqI64("remainder_num"); err != nil {
		return FXTerms{}, true, err
	}
	return t, true, nil
}
