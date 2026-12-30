package ledger

import (
	"context"
	"encoding/json"
	"time"
)

const (
	EntryTransfer    = "transfer"
	EntryHoldCapture = "hold_capture"
	EntryHoldVoid    = "hold_void"
	EntryHoldExpired = "hold_expired"

	HoldStatusActive   = "active"
	HoldStatusCaptured = "captured"
	HoldStatusVoided   = "voided"
	HoldStatusExpired  = "expired"
)

type Leg struct {
	AccountID   string `json:"account_id"`
	Direction   Side   `json:"direction"`
	AmountMinor int64  `json:"amount_minor"`
}

type CreateAccountReq struct {
	TenantID           string     `json:"tenant_id"`
	AccountID          string     `json:"account_id"`
	Name               string     `json:"name"`
	Currency           string     `json:"currency"`
	NormalSide         NormalSide `json:"normal_side"`
	EnforceNonNegative bool       `json:"enforce_non_negative"`
}

type Account struct {
	TenantID           string     `json:"tenant_id"`
	AccountID          string     `json:"account_id"`
	Name               string     `json:"name"`
	Currency           string     `json:"currency"`
	NormalSide         NormalSide `json:"normal_side"`
	EnforceNonNegative bool       `json:"enforce_non_negative"`
	CreatedAt          time.Time  `json:"created_at"`
}

type PostCommand struct {
	TenantID       string     `json:"tenant_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	Currency       string     `json:"currency"`
	Legs           []Leg      `json:"legs"`
	MetadataJSON   []byte     `json:"metadata,omitempty"`
	EffectiveAt    *time.Time `json:"effective_at,omitempty"`
}

type JournalEntry struct {
	EntryID        string          `json:"entry_id"`
	TenantID       string          `json:"tenant_id"`
	Seq            uint64          `json:"seq"`
	EntryType      string          `json:"entry_type"`
	IdempotencyKey string          `json:"idempotency_key"`
	HoldID         string          `json:"hold_id,omitempty"`
	Currency       string          `json:"currency"`
	Legs           []Leg           `json:"legs"`
	MetadataJSON   json.RawMessage `json:"metadata,omitempty"`
	EffectiveAt    *time.Time      `json:"effective_at,omitempty"`
	PrevHash       string          `json:"prev_hash"`
	EntryHash      string          `json:"entry_hash"`
	CommittedAt    time.Time       `json:"committed_at"`
	Replayed       bool            `json:"replayed"`
}

type HoldCommand struct {
	TenantID        string    `json:"tenant_id"`
	HoldID          string    `json:"hold_id,omitempty"`
	IdempotencyKey  string    `json:"idempotency_key"`
	DebitAccountID  string    `json:"debit_account_id"`
	CreditAccountID string    `json:"credit_account_id"`
	Currency        string    `json:"currency"`
	AmountMinor     int64     `json:"amount_minor"`
	ExpiresAt       time.Time `json:"expires_at"`
	MetadataJSON    []byte    `json:"metadata,omitempty"`
}

type Hold struct {
	HoldID          string          `json:"hold_id"`
	TenantID        string          `json:"tenant_id"`
	IdempotencyKey  string          `json:"idempotency_key"`
	DebitAccountID  string          `json:"debit_account_id"`
	CreditAccountID string          `json:"credit_account_id"`
	Currency        string          `json:"currency"`
	AmountMinor     int64           `json:"amount_minor"`
	CapturedMinor   int64           `json:"captured_minor"`
	Status          string          `json:"status"`
	CaptureEntryID  string          `json:"capture_entry_id,omitempty"`
	ExpiresAt       time.Time       `json:"expires_at"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
	MetadataJSON    json.RawMessage `json:"metadata,omitempty"`
	Replayed        bool            `json:"replayed"`
}

type CaptureCommand struct {
	TenantID       string `json:"tenant_id"`
	HoldID         string `json:"hold_id"`
	IdempotencyKey string `json:"idempotency_key"`
	AmountMinor    int64  `json:"amount_minor"`
	MetadataJSON   []byte `json:"metadata,omitempty"`
}

type AccountBalance struct {
	TenantID           string     `json:"tenant_id"`
	AccountID          string     `json:"account_id"`
	Currency           string     `json:"currency"`
	NormalSide         NormalSide `json:"normal_side"`
	EnforceNonNegative bool       `json:"enforce_non_negative"`
	PostedDebits       int64      `json:"posted_debits"`
	PostedCredits      int64      `json:"posted_credits"`
	PendingDebits      int64      `json:"pending_debits"`
	PendingCredits     int64      `json:"pending_credits"`
	PostedNormal       int64      `json:"posted_normal"`
	PendingOutflow     int64      `json:"pending_outflow"`
	Available          int64      `json:"available"`
}

type CurrencyTrialBalance struct {
	Currency       string `json:"currency"`
	PostedDebits   int64  `json:"posted_debits"`
	PostedCredits  int64  `json:"posted_credits"`
	PendingDebits  int64  `json:"pending_debits"`
	PendingCredits int64  `json:"pending_credits"`
}

type AuditReceipt struct {
	TenantID            string                 `json:"tenant_id"`
	Verified            bool                   `json:"verified"`
	EntriesChecked      uint64                 `json:"entries_checked"`
	AccountsChecked     int                    `json:"accounts_checked"`
	ActiveHoldsChecked  int                    `json:"active_holds_checked"`
	HeadSeq             uint64                 `json:"head_seq"`
	HeadHash            string                 `json:"head_hash"`
	MerkleRoot          string                 `json:"merkle_root,omitempty"`
	OutboxEventsChecked uint64                 `json:"outbox_events_checked,omitempty"`
	OutboxHeadSeq       uint64                 `json:"outbox_head_seq,omitempty"`
	OutboxHeadHash      string                 `json:"outbox_head_hash,omitempty"`
	CorruptedSeq        uint64                 `json:"corrupted_seq,omitempty"`
	ViolationReason     string                 `json:"violation_reason,omitempty"`
	TrialBalances       []CurrencyTrialBalance `json:"trial_balances,omitempty"`
	CheckedAt           time.Time              `json:"checked_at"`
}

// Engine defines the double-entry accounting, two-phase hold, and integrity auditor contract.
type Engine interface {
	CreateAccount(ctx context.Context, req CreateAccountReq) (Account, error)
	PostTransfer(ctx context.Context, cmd PostCommand) (JournalEntry, error)
	PlaceHold(ctx context.Context, cmd HoldCommand) (Hold, error)
	CaptureHold(ctx context.Context, cmd CaptureCommand) (JournalEntry, error)
	VoidHold(ctx context.Context, tenantID, holdID, idemKey string) (JournalEntry, error)
	SweepExpiredHolds(ctx context.Context, asOf time.Time, limit int) (int, error)
	GetBalance(ctx context.Context, tenantID, accountID string) (AccountBalance, error)
	VerifyIntegrity(ctx context.Context, tenantID string) (AuditReceipt, error)
}
