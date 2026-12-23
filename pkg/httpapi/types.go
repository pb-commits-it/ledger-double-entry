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
