package httpapi

import (
	"context"
	"encoding/json"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

type Options struct {
	AllowNonLoopback bool
	AllowedOrigins   []string
}

type TenantSweeper interface {
	SweepTenantExpiredHolds(ctx context.Context, tenantID string, asOf time.Time, limit int) (int, error)
}

type transferReq struct {
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Currency       string          `json:"currency"`
	Legs           []ledger.Leg    `json:"legs"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
	EffectiveAt    *time.Time      `json:"effective_at,omitempty"`
}

type holdReq struct {
	TenantID        string          `json:"tenant_id"`
	HoldID          string          `json:"hold_id,omitempty"`
	IdempotencyKey  string          `json:"idempotency_key,omitempty"`
	DebitAccountID  string          `json:"debit_account_id"`
	CreditAccountID string          `json:"credit_account_id"`
	Currency        string          `json:"currency"`
	AmountMinor     int64           `json:"amount_minor"`
	ExpiresAt       time.Time       `json:"expires_at"`
	Metadata        json.RawMessage `json:"metadata,omitempty"`
}

type captureReq struct {
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	AmountMinor    int64           `json:"amount_minor"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
}

type voidReq struct {
	TenantID       string `json:"tenant_id"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

type sweepReq struct {
	TenantID string `json:"tenant_id"`
	Limit    int    `json:"limit,omitempty"`
}

type fxConvertReq struct {
	TenantID                string              `json:"tenant_id"`
	IdempotencyKey          string              `json:"idempotency_key,omitempty"`
	SourceAccountID         string              `json:"source_account_id"`
	SourceClearingAccountID string              `json:"source_clearing_account_id"`
	FeeAccountID            string              `json:"fee_account_id,omitempty"`
	DestClearingAccountID   string              `json:"dest_clearing_account_id"`
	DestAccountID           string              `json:"dest_account_id"`
	RoundingAccountID       string              `json:"rounding_account_id"`
	SourceCurrency          string              `json:"source_currency"`
	DestCurrency            string              `json:"dest_currency"`
	SourceAmountMinor       int64               `json:"source_amount_minor"`
	FeeMinor                int64               `json:"fee_minor,omitempty"`
	RateNum                 int64               `json:"rate_num"`
	RateDen                 int64               `json:"rate_den"`
	RoundingMode            ledger.RoundingMode `json:"rounding_mode"`
	Metadata                json.RawMessage     `json:"metadata,omitempty"`
}

type batchEntryReq struct {
	Currency    string          `json:"currency"`
	Legs        []ledger.Leg    `json:"legs"`
	Metadata    json.RawMessage `json:"metadata,omitempty"`
	EffectiveAt *time.Time      `json:"effective_at,omitempty"`
}

type batchReq struct {
	TenantID       string          `json:"tenant_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Entries        []batchEntryReq `json:"entries"`
}

type scheduleReq struct {
	TenantID       string          `json:"tenant_id"`
	ScheduleID     string          `json:"schedule_id,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Currency       string          `json:"currency"`
	Legs           []ledger.Leg    `json:"legs"`
	EffectiveAt    time.Time       `json:"effective_at"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
}

type materializeReq struct {
	TenantID string `json:"tenant_id"`
	Limit    int    `json:"limit,omitempty"`
}

type cancelScheduleReq struct {
	TenantID       string `json:"tenant_id"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

type outboxAckReq struct {
	TenantID   string `json:"tenant_id"`
	ConsumerID string `json:"consumer_id"`
	AckSeq     uint64 `json:"ack_seq"`
}
