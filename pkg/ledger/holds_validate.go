package ledger

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
)

func rejectReservedIdemPrefix(idemKey string) error {
	if strings.HasPrefix(idemKey, "_sys_") {
		return fmt.Errorf("%w: idempotency_key prefix '_sys_' is reserved", ErrInvalidInput)
	}
	return nil
}

func ValidateHoldCommand(cmd HoldCommand) (HoldCommand, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return HoldCommand{}, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return HoldCommand{}, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return HoldCommand{}, err
	}
	if cmd.HoldID == "" {
		cmd.HoldID = DeterministicID("hld", cmd.TenantID, cmd.IdempotencyKey)
	} else if cmd.HoldID, err = ValidateIdentifier(cmd.HoldID, "hold_id"); err != nil {
		return HoldCommand{}, err
	}
	if cmd.DebitAccountID, err = ValidateIdentifier(cmd.DebitAccountID, "debit_account_id"); err != nil {
		return HoldCommand{}, err
	}
	if cmd.CreditAccountID, err = ValidateIdentifier(cmd.CreditAccountID, "credit_account_id"); err != nil {
		return HoldCommand{}, err
	}
	if cmd.DebitAccountID == cmd.CreditAccountID {
		return HoldCommand{}, fmt.Errorf("%w: debit_account_id and credit_account_id must differ", ErrInvalidInput)
	}
	if cmd.Currency, err = ValidateCurrency(cmd.Currency); err != nil {
		return HoldCommand{}, err
	}
	if cmd.AmountMinor <= 0 {
		return HoldCommand{}, ErrInvalidAmount
	}
	if cmd.ExpiresAt.IsZero() {
		return HoldCommand{}, fmt.Errorf("%w: expires_at is required", ErrInvalidInput)
	}
	cmd.ExpiresAt = cmd.ExpiresAt.UTC()
	if cmd.MetadataJSON, err = NormalizeMetadataJSON(cmd.MetadataJSON); err != nil {
		return HoldCommand{}, err
	}
	if err := RejectReservedMetadataKeys(cmd.MetadataJSON); err != nil {
		return HoldCommand{}, err
	}
	return cmd, nil
}

func ComputeHoldRequestHash(cmd HoldCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "place_hold:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	WriteLenPrefixedString(h, cmd.HoldID)
	WriteLenPrefixedString(h, cmd.DebitAccountID)
	WriteLenPrefixedString(h, cmd.CreditAccountID)
	WriteLenPrefixedString(h, cmd.Currency)
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[:8], uint64(cmd.AmountMinor))
	binary.BigEndian.PutUint64(buf[8:], uint64(cmd.ExpiresAt.UTC().UnixNano()))
	_, _ = h.Write(buf[:])
	WriteLenPrefixedBytes(h, cmd.MetadataJSON)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func ValidateCaptureCommand(cmd CaptureCommand) (CaptureCommand, error) {
	var err error
	if cmd.TenantID, err = ValidateIdentifier(cmd.TenantID, "tenant_id"); err != nil {
		return CaptureCommand{}, err
	}
	if cmd.HoldID, err = ValidateIdentifier(cmd.HoldID, "hold_id"); err != nil {
		return CaptureCommand{}, err
	}
	if cmd.IdempotencyKey, err = ValidateIdentifier(cmd.IdempotencyKey, "idempotency_key"); err != nil {
		return CaptureCommand{}, err
	}
	if err := rejectReservedIdemPrefix(cmd.IdempotencyKey); err != nil {
		return CaptureCommand{}, err
	}
	if cmd.AmountMinor <= 0 {
		return CaptureCommand{}, ErrInvalidAmount
	}
	if cmd.MetadataJSON, err = NormalizeMetadataJSON(cmd.MetadataJSON); err != nil {
		return CaptureCommand{}, err
	}
	if err := RejectReservedMetadataKeys(cmd.MetadataJSON); err != nil {
		return CaptureCommand{}, err
	}
	return cmd, nil
}

func ComputeCaptureRequestHash(cmd CaptureCommand) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, "capture_hold:v1")
	WriteLenPrefixedString(h, cmd.TenantID)
	WriteLenPrefixedString(h, cmd.HoldID)
	var amtBuf [8]byte
	binary.BigEndian.PutUint64(amtBuf[:], uint64(cmd.AmountMinor))
	_, _ = h.Write(amtBuf[:])
	WriteLenPrefixedBytes(h, cmd.MetadataJSON)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func ValidateVoidInputs(tenantID, holdID, idemKey string) (string, string, string, [32]byte, error) {
	tID, err := ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return "", "", "", [32]byte{}, err
	}
	hID, err := ValidateIdentifier(holdID, "hold_id")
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
	return tID, hID, iKey, ComputeSweepOrVoidHash("void_hold:v1", tID, hID), nil
}

func ComputeSweepOrVoidHash(tag, tenantID, holdID string) [32]byte {
	h := sha256.New()
	WriteLenPrefixedString(h, tag)
	WriteLenPrefixedString(h, tenantID)
	WriteLenPrefixedString(h, holdID)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}
