package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

var _ ledger.PointInTimeAuditEngine = (*Store)(nil)

func (s *Store) GetTrialBalanceAt(ctx context.Context, query ledger.TrialBalanceQuery) (ledger.TrialBalanceSnapshot, error) {
	validQ, mode, err := ledger.ValidateTrialBalanceQuery(query)
	if err != nil {
		return ledger.TrialBalanceSnapshot{}, err
	}

	roTx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ledger.TrialBalanceSnapshot{}, err
	}
	defer func() { _ = roTx.Rollback() }()

	var headSeqI64 int64
	var headHashBytes []byte
	err = roTx.QueryRowContext(ctx,
		`SELECT last_seq, last_hash FROM tenant_heads WHERE tenant_id = ?`, validQ.TenantID,
	).Scan(&headSeqI64, &headHashBytes)
	if errors.Is(err, sql.ErrNoRows) {
		if mode == ledger.TrialBalanceModeSeq && *validQ.AsOfSeq > 0 {
			return ledger.TrialBalanceSnapshot{}, ledger.ErrSequenceOutOfRange
		}
		var zero [32]byte
		zeroHex := hex.EncodeToString(zero[:])
		return ledger.TrialBalanceSnapshot{
			TenantID:         validQ.TenantID,
			Mode:             mode,
			CutSeq:           0,
			CutHash:          zeroHex,
			SnapshotHeadSeq:  0,
			SnapshotHeadHash: zeroHex,
			EntriesIncluded:  0,
			Accounts:         []ledger.AccountTrialSnapshot{},
			TrialBalances:    []ledger.CurrencyTrialBalance{},
			ComputedAt:       time.Now().UTC(),
		}, nil
	}
	if err != nil {
		return ledger.TrialBalanceSnapshot{}, err
	}

	headSeq := uint64(headSeqI64)
	var headHash [32]byte
	copy(headHash[:], headHashBytes)
	headHashHex := hex.EncodeToString(headHash[:])

	var cutSeq uint64
	var cutHashHex string
	var entriesIncluded uint64

	resolveHashAt := func(seq uint64) (string, error) {
		if seq == 0 {
			var zero [32]byte
			return hex.EncodeToString(zero[:]), nil
		}
		if seq == headSeq {
			return headHashHex, nil
		}
		var h []byte
		err := roTx.QueryRowContext(ctx,
			`SELECT entry_hash FROM journal_entries WHERE tenant_id = ? AND seq = ?`,
			validQ.TenantID, int64(seq),
		).Scan(&h)
		if errors.Is(err, sql.ErrNoRows) || len(h) != 32 {
			return "", fmt.Errorf("%w: missing journal entry at seq %d", ledger.ErrIntegrityViolation, seq)
		}
		if err != nil {
			return "", err
		}
		return hex.EncodeToString(h), nil
	}

	switch mode {
	case ledger.TrialBalanceModeHead:
		cutSeq = headSeq
		cutHashHex = headHashHex
		entriesIncluded = headSeq
	case ledger.TrialBalanceModeSeq:
		target := *validQ.AsOfSeq
		if target > headSeq {
			return ledger.TrialBalanceSnapshot{}, ledger.ErrSequenceOutOfRange
		}
		cutSeq = target
		entriesIncluded = target
		if cutHashHex, err = resolveHashAt(cutSeq); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
	case ledger.TrialBalanceModeCommittedAt:
		asOfNs := validQ.AsOfCommittedAt.UTC().UnixNano()
		var cutI64 int64
		if err := roTx.QueryRowContext(ctx,
			`SELECT COALESCE(MIN(seq) - 1, ?) FROM journal_entries WHERE tenant_id = ? AND committed_ns > ?`,
			headSeqI64, validQ.TenantID, asOfNs,
		).Scan(&cutI64); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
		if cutI64 < 0 {
			cutI64 = 0
		}
		cutSeq = uint64(cutI64)
		entriesIncluded = cutSeq
		if cutHashHex, err = resolveHashAt(cutSeq); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
	case ledger.TrialBalanceModeEffectiveAt:
		asOfNs := validQ.AsOfEffectiveAt.UTC().UnixNano()
		cutSeq = headSeq
		cutHashHex = headHashHex
		var cnt int64
		if err := roTx.QueryRowContext(ctx,
			`SELECT COUNT(*)
			 FROM journal_entries e
			 LEFT JOIN journal_entry_effective_dates d
			   ON d.tenant_id = e.tenant_id AND d.entry_seq = e.seq
			 WHERE e.tenant_id = ? AND COALESCE(d.effective_ns, e.committed_ns) <= ?`,
			validQ.TenantID, asOfNs,
		).Scan(&cnt); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
		entriesIncluded = uint64(cnt)
	}

	postedByAcct := make(map[string][2]int64)
	if mode == ledger.TrialBalanceModeEffectiveAt {
		asOfNs := validQ.AsOfEffectiveAt.UTC().UnixNano()
		pRows, err := roTx.QueryContext(ctx,
			`SELECT p.account_id, p.direction, p.amount_minor
			 FROM ledger_postings p
			 INNER JOIN journal_entries e
			   ON e.tenant_id = p.tenant_id AND e.seq = p.entry_seq
			 LEFT JOIN journal_entry_effective_dates d
			   ON d.tenant_id = e.tenant_id AND d.entry_seq = e.seq
			 WHERE e.tenant_id = ? AND COALESCE(d.effective_ns, e.committed_ns) <= ?`,
			validQ.TenantID, asOfNs,
		)
		if err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
		var scanErr error
		for pRows.Next() {
			var acctID string
			var dir int
			var amt int64
			if err := pRows.Scan(&acctID, &dir, &amt); err != nil {
				scanErr = err
				break
			}
			pair := postedByAcct[acctID]
			if ledger.Side(dir) == ledger.Debit {
				if pair[0], scanErr = ledger.CheckedAddInt64(pair[0], amt); scanErr != nil {
					break
				}
			} else {
				if pair[1], scanErr = ledger.CheckedAddInt64(pair[1], amt); scanErr != nil {
					break
				}
			}
			postedByAcct[acctID] = pair
		}
		_ = pRows.Close()
		if scanErr != nil {
			return ledger.TrialBalanceSnapshot{}, scanErr
		}
		if err := pRows.Err(); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
	} else if cutSeq > 0 {
		pRows, err := roTx.QueryContext(ctx,
			`SELECT account_id, direction, amount_minor
			 FROM ledger_postings
			 WHERE tenant_id = ? AND entry_seq <= ?`,
			validQ.TenantID, int64(cutSeq),
		)
		if err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
		var scanErr error
		for pRows.Next() {
			var acctID string
			var dir int
			var amt int64
			if err := pRows.Scan(&acctID, &dir, &amt); err != nil {
				scanErr = err
				break
			}
			pair := postedByAcct[acctID]
			if ledger.Side(dir) == ledger.Debit {
				if pair[0], scanErr = ledger.CheckedAddInt64(pair[0], amt); scanErr != nil {
					break
				}
			} else {
				if pair[1], scanErr = ledger.CheckedAddInt64(pair[1], amt); scanErr != nil {
					break
				}
			}
			postedByAcct[acctID] = pair
		}
		_ = pRows.Close()
		if scanErr != nil {
			return ledger.TrialBalanceSnapshot{}, scanErr
		}
		if err := pRows.Err(); err != nil {
			return ledger.TrialBalanceSnapshot{}, err
		}
	}

	aRows, err := roTx.QueryContext(ctx,
		`SELECT account_id, currency, normal_side, enforce_non_negative,
		        posted_debits, posted_credits, pending_debits, pending_credits
		 FROM accounts WHERE tenant_id = ? ORDER BY account_id ASC`, validQ.TenantID,
	)
	if err != nil {
		return ledger.TrialBalanceSnapshot{}, err
	}
	accounts := make([]ledger.AccountTrialSnapshot, 0)
	trialByCurr := make(map[string]*ledger.CurrencyTrialBalance)
	var acctErr error
	for aRows.Next() {
		var acctID, curr string
		var nSide ledger.NormalSide
		var nonNeg int
		var curDeb, curCred, pendDeb, pendCred int64
		if err := aRows.Scan(&acctID, &curr, &nSide, &nonNeg, &curDeb, &curCred, &pendDeb, &pendCred); err != nil {
			acctErr = err
			break
		}
		pair := postedByAcct[acctID]
		bal, err := ledger.ComputeAccountBalance(validQ.TenantID, acctID, curr, nSide, false, pair[0], pair[1], 0, 0)
		if err != nil {
			acctErr = err
			break
		}
		accounts = append(accounts, ledger.AccountTrialSnapshot{
			AccountID:     acctID,
			Currency:      curr,
			NormalSide:    nSide,
			PostedDebits:  pair[0],
			PostedCredits: pair[1],
			PostedNormal:  bal.PostedNormal,
		})
		tb := trialByCurr[curr]
		if tb == nil {
			tb = &ledger.CurrencyTrialBalance{Currency: curr}
			trialByCurr[curr] = tb
		}
		if tb.PostedDebits, acctErr = ledger.CheckedAddInt64(tb.PostedDebits, pair[0]); acctErr != nil {
			break
		}
		if tb.PostedCredits, acctErr = ledger.CheckedAddInt64(tb.PostedCredits, pair[1]); acctErr != nil {
			break
		}
	}
	_ = aRows.Close()
	if acctErr != nil {
		return ledger.TrialBalanceSnapshot{}, acctErr
	}
	if err := aRows.Err(); err != nil {
		return ledger.TrialBalanceSnapshot{}, err
	}

	currencies := make([]string, 0, len(trialByCurr))
	for c := range trialByCurr {
		currencies = append(currencies, c)
	}
	slices.Sort(currencies)
	tbs := make([]ledger.CurrencyTrialBalance, len(currencies))
	for i, c := range currencies {
		tb := *trialByCurr[c]
		if tb.PostedDebits != tb.PostedCredits {
			return ledger.TrialBalanceSnapshot{}, fmt.Errorf("%w: point-in-time trial balance drift for currency %s: debits=%d credits=%d", ledger.ErrIntegrityViolation, c, tb.PostedDebits, tb.PostedCredits)
		}
		tbs[i] = tb
	}

	return ledger.TrialBalanceSnapshot{
		TenantID:         validQ.TenantID,
		Mode:             mode,
		CutSeq:           cutSeq,
		CutHash:          cutHashHex,
		SnapshotHeadSeq:  headSeq,
		SnapshotHeadHash: headHashHex,
		EntriesIncluded:  entriesIncluded,
		Accounts:         accounts,
		TrialBalances:    tbs,
		ComputedAt:       time.Now().UTC(),
	}, nil
}

func (s *Store) ExportAuditProof(ctx context.Context, req ledger.AuditProofRequest) (ledger.AuditProofBundle, error) {
	tID, err := ledger.ValidateIdentifier(req.TenantID, "tenant_id")
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}
	if req.Seq == 0 {
		return ledger.AuditProofBundle{}, ledger.ErrSequenceOutOfRange
	}

	roTx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}
	defer func() { _ = roTx.Rollback() }()

	var headSeqI64 int64
	var headHashBytes []byte
	err = roTx.QueryRowContext(ctx,
		`SELECT last_seq, last_hash FROM tenant_heads WHERE tenant_id = ?`, tID,
	).Scan(&headSeqI64, &headHashBytes)
	if errors.Is(err, sql.ErrNoRows) || headSeqI64 == 0 {
		return ledger.AuditProofBundle{}, ledger.ErrSequenceOutOfRange
	}
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}

	headSeq := uint64(headSeqI64)
	upToSeq := req.UpToSeq
	if upToSeq == 0 {
		upToSeq = headSeq
	}
	if req.Seq > upToSeq || upToSeq > headSeq || req.AnchorSeq > upToSeq {
		return ledger.AuditProofBundle{}, ledger.ErrSequenceOutOfRange
	}

	// Load target entry + legs via a single LEFT JOIN.
	eRows, err := roTx.QueryContext(ctx,
		`SELECT e.seq, e.entry_id, e.entry_type, e.idempotency_key, e.hold_id,
		        e.currency, e.metadata_json, e.committed_ns, e.prev_hash, e.entry_hash,
		        p.account_id, p.direction, p.amount_minor
		 FROM journal_entries e
		 LEFT JOIN ledger_postings p
		   ON p.tenant_id = e.tenant_id AND p.entry_seq = e.seq
		 WHERE e.tenant_id = ? AND e.seq = ?
		 ORDER BY p.leg_index ASC`, tID, int64(req.Seq),
	)
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}
	var (
		found                               bool
		entryID, entryType, idemKey, holdID string
		currency, metaJSON                  string
		committedNs                         int64
		entryPrevHash, entryHashBytes       []byte
		legs                                = []ledger.Leg{}
		scanErr                             error
	)
	for eRows.Next() {
		var seqI64 int64
		var pAcct sql.NullString
		var pDir, pAmt sql.NullInt64
		if err := eRows.Scan(
			&seqI64, &entryID, &entryType, &idemKey, &holdID,
			&currency, &metaJSON, &committedNs, &entryPrevHash, &entryHashBytes,
			&pAcct, &pDir, &pAmt,
		); err != nil {
			scanErr = err
			break
		}
		found = true
		if pAcct.Valid {
			legs = append(legs, ledger.Leg{
				AccountID: pAcct.String, Direction: ledger.Side(pDir.Int64), AmountMinor: pAmt.Int64,
			})
		}
	}
	_ = eRows.Close()
	if scanErr != nil {
		return ledger.AuditProofBundle{}, scanErr
	}
	if err := eRows.Err(); err != nil {
		return ledger.AuditProofBundle{}, err
	}
	if !found || len(entryPrevHash) != 32 || len(entryHashBytes) != 32 {
		return ledger.AuditProofBundle{}, fmt.Errorf("%w: missing or malformed journal entry at seq %d", ledger.ErrIntegrityViolation, req.Seq)
	}

	// Stream 1..upToSeq and verify strict contiguity, prev_hash linkage from genesis, and head hash parity.
	hRows, err := roTx.QueryContext(ctx,
		`SELECT seq, prev_hash, entry_hash
		 FROM journal_entries
		 WHERE tenant_id = ? AND seq <= ?
		 ORDER BY seq ASC`, tID, int64(upToSeq),
	)
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}
	hashes := make([][32]byte, 0, upToSeq)
	var expectedPrev [32]byte
	expectedSeq := uint64(1)
	var chainErr error
	for hRows.Next() {
		var seqI64 int64
		var pHash, eHash []byte
		if err := hRows.Scan(&seqI64, &pHash, &eHash); err != nil {
			chainErr = err
			break
		}
		if uint64(seqI64) != expectedSeq {
			chainErr = fmt.Errorf("%w: non-contiguous sequence during proof export: expected %d got %d", ledger.ErrIntegrityViolation, expectedSeq, seqI64)
			break
		}
		if len(pHash) != 32 || len(eHash) != 32 || !bytes.Equal(pHash, expectedPrev[:]) {
			chainErr = fmt.Errorf("%w: broken prev_hash linkage during proof export at seq %d", ledger.ErrIntegrityViolation, expectedSeq)
			break
		}
		var hArr [32]byte
		copy(hArr[:], eHash)
		hashes = append(hashes, hArr)
		expectedPrev = hArr
		expectedSeq++
	}
	_ = hRows.Close()
	if chainErr != nil {
		return ledger.AuditProofBundle{}, chainErr
	}
	if err := hRows.Err(); err != nil {
		return ledger.AuditProofBundle{}, err
	}
	if uint64(len(hashes)) != upToSeq {
		return ledger.AuditProofBundle{}, fmt.Errorf("%w: prefix length mismatch during proof export: got %d want %d", ledger.ErrIntegrityViolation, len(hashes), upToSeq)
	}
	if !bytes.Equal(hashes[req.Seq-1][:], entryHashBytes) {
		return ledger.AuditProofBundle{}, fmt.Errorf("%w: entry_hash mismatch at seq %d during proof export", ledger.ErrIntegrityViolation, req.Seq)
	}
	if upToSeq == headSeq && !bytes.Equal(hashes[headSeq-1][:], headHashBytes) {
		return ledger.AuditProofBundle{}, fmt.Errorf("%w: head_hash mismatch against tenant_heads during proof export", ledger.ErrIntegrityViolation)
	}

	merkleRoot := ledger.ComputeMerkleRoot(hashes)
	inclusion, err := ledger.BuildMerkleInclusionProof(hashes, req.Seq-1)
	if err != nil {
		return ledger.AuditProofBundle{}, err
	}

	var anchorRootHex string
	var consistency []string
	if req.AnchorSeq > 0 {
		anchorRoot := ledger.ComputeMerkleRoot(hashes[:req.AnchorSeq])
		anchorRootHex = hex.EncodeToString(anchorRoot[:])
		consistency, err = ledger.BuildMerkleConsistencyProof(hashes, req.AnchorSeq)
		if err != nil {
			return ledger.AuditProofBundle{}, err
		}
	}

	var effPtr *time.Time
	if effNs, ok, err := ledger.ParseEffectiveAtMetadata([]byte(metaJSON)); ok && err == nil {
		eff := time.Unix(0, effNs).UTC()
		effPtr = &eff
	}

	entry := ledger.JournalEntry{
		EntryID:        entryID,
		TenantID:       tID,
		Seq:            req.Seq,
		EntryType:      entryType,
		IdempotencyKey: idemKey,
		HoldID:         holdID,
		Currency:       currency,
		Legs:           legs,
		MetadataJSON:   json.RawMessage(metaJSON),
		EffectiveAt:    effPtr,
		PrevHash:       hex.EncodeToString(entryPrevHash),
		EntryHash:      hex.EncodeToString(entryHashBytes),
		CommittedAt:    time.Unix(0, committedNs).UTC(),
		Replayed:       false,
	}

	return ledger.AuditProofBundle{
		ProofVersion:      ledger.AuditProofVersion,
		TenantID:          tID,
		UpToSeq:           upToSeq,
		HeadHash:          hex.EncodeToString(hashes[upToSeq-1][:]),
		MerkleRoot:        hex.EncodeToString(merkleRoot[:]),
		Entry:             entry,
		EntryCommittedNs:  committedNs,
		EntryMetadataJSON: metaJSON,
		InclusionProof:    inclusion,
		AnchorSeq:         req.AnchorSeq,
		AnchorMerkleRoot:  anchorRootHex,
		ConsistencyProof:  consistency,
	}, nil
}
