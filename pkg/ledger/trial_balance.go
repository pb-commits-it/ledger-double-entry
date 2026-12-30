package ledger

import (
	"context"
	"fmt"
	"time"
)

const (
	TrialBalanceModeHead        = "head"
	TrialBalanceModeSeq         = "seq"
	TrialBalanceModeCommittedAt = "committed_at"
	TrialBalanceModeEffectiveAt = "effective_at"
)

// TrialBalanceQuery selects a point-in-time snapshot mode. At most one selector may be set.
type TrialBalanceQuery struct {
	TenantID        string     `json:"tenant_id"`
	AsOfSeq         *uint64    `json:"as_of_seq,omitempty"`
	AsOfCommittedAt *time.Time `json:"as_of_committed_at,omitempty"`
	AsOfEffectiveAt *time.Time `json:"as_of_effective_at,omitempty"`
}

func ValidateTrialBalanceQuery(q TrialBalanceQuery) (TrialBalanceQuery, string, error) {
	tID, err := ValidateIdentifier(q.TenantID, "tenant_id")
	if err != nil {
		return TrialBalanceQuery{}, "", err
	}
	q.TenantID = tID

	selectors := 0
	mode := TrialBalanceModeHead
	if q.AsOfSeq != nil {
		selectors++
		mode = TrialBalanceModeSeq
	}
	if q.AsOfCommittedAt != nil {
		selectors++
		mode = TrialBalanceModeCommittedAt
		utc := q.AsOfCommittedAt.UTC()
		if utc.IsZero() {
			return TrialBalanceQuery{}, "", fmt.Errorf("%w: as_of_committed_at must be non-zero", ErrInvalidInput)
		}
		q.AsOfCommittedAt = &utc
	}
	if q.AsOfEffectiveAt != nil {
		selectors++
		mode = TrialBalanceModeEffectiveAt
		utc, err := ValidateEffectiveAt(*q.AsOfEffectiveAt)
		if err != nil {
			return TrialBalanceQuery{}, "", err
		}
		q.AsOfEffectiveAt = &utc
	}
	if selectors > 1 {
		return TrialBalanceQuery{}, "", fmt.Errorf("%w: at most one of as_of_seq, as_of_committed_at, or as_of_effective_at may be specified", ErrInvalidInput)
	}
	return q, mode, nil
}

type AccountTrialSnapshot struct {
	AccountID     string     `json:"account_id"`
	Currency      string     `json:"currency"`
	NormalSide    NormalSide `json:"normal_side"`
	PostedDebits  int64      `json:"posted_debits"`
	PostedCredits int64      `json:"posted_credits"`
	PostedNormal  int64      `json:"posted_normal"`
}

type TrialBalanceSnapshot struct {
	TenantID         string                 `json:"tenant_id"`
	Mode             string                 `json:"mode"`
	CutSeq           uint64                 `json:"cut_seq"`
	CutHash          string                 `json:"cut_hash"`
	SnapshotHeadSeq  uint64                 `json:"snapshot_head_seq"`
	SnapshotHeadHash string                 `json:"snapshot_head_hash"`
	EntriesIncluded  uint64                 `json:"entries_included"`
	Accounts         []AccountTrialSnapshot `json:"accounts"`
	TrialBalances    []CurrencyTrialBalance `json:"trial_balances"`
	ComputedAt       time.Time              `json:"computed_at"`
}

type AuditProofRequest struct {
	TenantID  string `json:"tenant_id"`
	Seq       uint64 `json:"seq"`
	UpToSeq   uint64 `json:"up_to_seq,omitempty"`
	AnchorSeq uint64 `json:"anchor_seq,omitempty"`
}

// PointInTimeAuditEngine defines MVCC point-in-time trial balances and Merkle proof export.
type PointInTimeAuditEngine interface {
	GetTrialBalanceAt(ctx context.Context, query TrialBalanceQuery) (TrialBalanceSnapshot, error)
	ExportAuditProof(ctx context.Context, req AuditProofRequest) (AuditProofBundle, error)
}
