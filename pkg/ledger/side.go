package ledger

import (
	"fmt"
	"strings"
)

// NormalSide specifies whether an account's positive normal balance sits on the debit or credit side.
type NormalSide uint8

const (
	DebitNormal  NormalSide = 1 // Asset or Expense
	CreditNormal NormalSide = 2 // Liability, Equity, or Revenue
)

func (n NormalSide) Valid() bool { return n == DebitNormal || n == CreditNormal }

func (n NormalSide) String() string {
	switch n {
	case DebitNormal:
		return "debit_normal"
	case CreditNormal:
		return "credit_normal"
	default:
		return "invalid"
	}
}

func (n NormalSide) MarshalText() ([]byte, error) {
	if !n.Valid() {
		return nil, fmt.Errorf("%w: invalid normal_side %d", ErrInvalidInput, n)
	}
	return []byte(n.String()), nil
}

func (n *NormalSide) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "debit_normal", "debit":
		*n = DebitNormal
	case "credit_normal", "credit":
		*n = CreditNormal
	default:
		return fmt.Errorf("%w: unrecognized normal_side %q", ErrInvalidInput, string(text))
	}
	return nil
}

// Side represents the direction of an individual posting leg.
type Side uint8

const (
	Debit  Side = 1
	Credit Side = 2
)

func (s Side) Valid() bool { return s == Debit || s == Credit }

func (s Side) String() string {
	switch s {
	case Debit:
		return "debit"
	case Credit:
		return "credit"
	default:
		return "invalid"
	}
}

func (s Side) MarshalText() ([]byte, error) {
	if !s.Valid() {
		return nil, fmt.Errorf("%w: invalid side %d", ErrInvalidInput, s)
	}
	return []byte(s.String()), nil
}

func (s *Side) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "debit":
		*s = Debit
	case "credit":
		*s = Credit
	default:
		return fmt.Errorf("%w: unrecognized side %q", ErrInvalidInput, string(text))
	}
	return nil
}
