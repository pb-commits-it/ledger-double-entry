package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// VerifyIntegrity streams every journal entry, posting, active hold, and account inside a
// RepeatableRead read-only transaction to detect tampering or conservation drift.
func (s *Store) VerifyIntegrity(ctx context.Context, tenantID string) (ledger.AuditReceipt, error) {
	tID, err := ledger.ValidateIdentifier(tenantID, "tenant_id")
	if err != nil {
		return ledger.AuditReceipt{}, err
	}

	roTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer func() { _ = roTx.Rollback(context.Background()) }()

	var headSeqI64 int64
	var headHashBytes []byte
	err = roTx.QueryRow(ctx,
		`SELECT last_seq, last_hash FROM tenant_heads WHERE tenant_id = $1`, tID,
	).Scan(&headSeqI64, &headHashBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		var zero [32]byte
		return ledger.NewChainAuditor(tID, 0, zero).Finalize()
	}
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	var headHash [32]byte
	copy(headHash[:], headHashBytes)
	auditor := ledger.NewChainAuditor(tID, uint64(headSeqI64), headHash)

	pRows, err := roTx.Query(ctx,
		`SELECT entry_seq, account_id, direction, amount_minor
		 FROM ledger_postings WHERE tenant_id = $1
		 ORDER BY entry_seq ASC, leg_index ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer pRows.Close()

	hasPosting := pRows.Next()
	var pSeq int64
	var pAcct string
	var pDir int
	var pAmt int64
	readPosting := func() error {
		return pRows.Scan(&pSeq, &pAcct, &pDir, &pAmt)
	}
	if hasPosting {
		if err := readPosting(); err != nil {
			return ledger.AuditReceipt{}, err
		}
	}

	eRows, err := roTx.Query(ctx,
		`SELECT seq, entry_type, idempotency_key, currency, committed_ns, prev_hash, entry_hash
		 FROM journal_entries WHERE tenant_id = $1
		 ORDER BY seq ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer eRows.Close()

	for eRows.Next() {
		var seqI64, committedNs int64
		var entryType, idemKey, currency string
		var prevHash, entryHash []byte
		if err := eRows.Scan(&seqI64, &entryType, &idemKey, &currency, &committedNs, &prevHash, &entryHash); err != nil {
			return ledger.AuditReceipt{}, err
		}
		if hasPosting && pSeq < seqI64 {
			_ = auditor.FinishEntryStream(true, uint64(pSeq))
			return auditor.Receipt(), ledger.ErrIntegrityViolation
		}
		var legs []ledger.Leg
		for hasPosting && pSeq == seqI64 {
			legs = append(legs, ledger.Leg{
				AccountID: pAcct, Direction: ledger.Side(pDir), AmountMinor: pAmt,
			})
			hasPosting = pRows.Next()
			if hasPosting {
				if err := readPosting(); err != nil {
					return ledger.AuditReceipt{}, err
				}
			}
		}
		if err := auditor.FeedEntry(uint64(seqI64), entryType, idemKey, currency, committedNs, prevHash, entryHash, legs); err != nil {
			return auditor.Receipt(), ledger.ErrIntegrityViolation
		}
	}
	if err := eRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	if err := pRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	if err := auditor.FinishEntryStream(hasPosting, uint64(pSeq)); err != nil {
		return auditor.Receipt(), ledger.ErrIntegrityViolation
	}

	hRows, err := roTx.Query(ctx,
		`SELECT debit_account_id, credit_account_id, amount_minor FROM holds WHERE tenant_id = $1 AND status = $2`,
		tID, ledger.HoldStatusActive,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer hRows.Close()
	for hRows.Next() {
		var deb, cred string
		var amt int64
		if err := hRows.Scan(&deb, &cred, &amt); err != nil {
			return ledger.AuditReceipt{}, err
		}
		if err := auditor.FeedActiveHold(deb, cred, amt); err != nil {
			return auditor.Receipt(), ledger.ErrIntegrityViolation
		}
	}
	if err := hRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}

	aRows, err := roTx.Query(ctx,
		`SELECT account_id, currency, normal_side, enforce_non_negative,
		        posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts WHERE tenant_id = $1 ORDER BY account_id COLLATE "C" ASC`, tID,
	)
	if err != nil {
		return ledger.AuditReceipt{}, err
	}
	defer aRows.Close()
	for aRows.Next() {
		var acctID, curr string
		var nSide ledger.NormalSide
		var nonNeg bool
		var pDeb, pCred, pendDeb, pendCred int64
		if err := aRows.Scan(&acctID, &curr, &nSide, &nonNeg, &pDeb, &pCred, &pendDeb, &pendCred); err != nil {
			return ledger.AuditReceipt{}, err
		}
		if err := auditor.FeedAccount(acctID, curr, nSide, nonNeg, pDeb, pCred, pendDeb, pendCred); err != nil {
			return auditor.Receipt(), ledger.ErrIntegrityViolation
		}
	}
	if err := aRows.Err(); err != nil {
		return ledger.AuditReceipt{}, err
	}
	return auditor.Finalize()
}
