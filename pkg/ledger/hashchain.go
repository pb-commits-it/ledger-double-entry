package ledger

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"
)

// CanonicalizeLegs returns a sorted copy of legs ordered by (AccountID, Direction, AmountMinor)
// using raw UTF-8 byte order so entry hashes are deterministic regardless of row scan order.
func CanonicalizeLegs(legs []Leg) []Leg {
	cp := make([]Leg, len(legs))
	copy(cp, legs)
	slices.SortFunc(cp, func(a, b Leg) int {
		if c := cmp.Compare(a.AccountID, b.AccountID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Direction, b.Direction); c != 0 {
			return c
		}
		return cmp.Compare(a.AmountMinor, b.AmountMinor)
	})
	return cp
}

// ComputeEntryHash commits seq, prev_hash[32], entry_id, entry_type, tenant_id, idem_key,
// hold_id, currency, committed_ns, metadata_json, and canonical_legs with length prefixes.
func ComputeEntryHash(
	seq uint64,
	prevHash [32]byte,
	entryID, entryType, tenantID, idemKey, holdID, currency string,
	committedNs int64,
	metadataJSON []byte,
	legs []Leg,
) [32]byte {
	h := sha256.New()
	var buf8 [8]byte
	binary.BigEndian.PutUint64(buf8[:], seq)
	_, _ = h.Write(buf8[:])
	_, _ = h.Write(prevHash[:])
	WriteLenPrefixedString(h, entryID)
	WriteLenPrefixedString(h, entryType)
	WriteLenPrefixedString(h, tenantID)
	WriteLenPrefixedString(h, idemKey)
	WriteLenPrefixedString(h, holdID)
	WriteLenPrefixedString(h, currency)
	binary.BigEndian.PutUint64(buf8[:], uint64(committedNs))
	_, _ = h.Write(buf8[:])
	WriteLenPrefixedBytes(h, metadataJSON)

	canon := CanonicalizeLegs(legs)
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(canon)))
	_, _ = h.Write(countBuf[:])
	for _, leg := range canon {
		WriteLenPrefixedString(h, leg.AccountID)
		_, _ = h.Write([]byte{byte(leg.Direction)})
		binary.BigEndian.PutUint64(buf8[:], uint64(leg.AmountMinor))
		_, _ = h.Write(buf8[:])
	}

	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

type auditedFXEntry struct {
	seq           uint64
	idemKey       string
	currency      string
	canonicalLegs []Leg
	terms         FXTerms
	matched       bool
}

// ChainAuditor performs O(accounts)-memory streaming verification of a tenant's hash chain,
// double-entry leg balance, active-hold pending buckets, and per-currency trial balance.
type ChainAuditor struct {
	tenantID            string
	headSeq             uint64
	headHash            [32]byte
	expectedSeq         uint64
	prevHash            [32]byte
	entriesChecked      uint64
	holdsChecked        int
	accountsChecked     int
	seenAccounts        map[string]bool
	calcPostedDeb       map[string]int64
	calcPostedCred      map[string]int64
	calcPendDeb         map[string]int64
	calcPendCred        map[string]int64
	trialByCurr         map[string]*CurrencyTrialBalance
	fxEntries           map[uint64]*auditedFXEntry
	effectiveFromSeq    uint64
	parsedEffDates      map[uint64]int64
	requiredEffDates    map[uint64]bool
	matchedEffDates     map[uint64]bool
	merkleAcc           streamingMerkleAcc
	outboxHeadSeq       uint64
	outboxHeadHash      [32]byte
	expectedOutboxSeq   uint64
	prevOutboxHash      [32]byte
	outboxEventsChecked uint64
	minOutboxJournalSeq uint64
	corruptedSeq        uint64
	violation           string
}

func NewChainAuditor(tenantID string, headSeq uint64, headHash [32]byte) *ChainAuditor {
	return &ChainAuditor{
		tenantID:          tenantID,
		headSeq:           headSeq,
		headHash:          headHash,
		expectedSeq:       1,
		seenAccounts:      make(map[string]bool),
		calcPostedDeb:     make(map[string]int64),
		calcPostedCred:    make(map[string]int64),
		calcPendDeb:       make(map[string]int64),
		calcPendCred:      make(map[string]int64),
		trialByCurr:       make(map[string]*CurrencyTrialBalance),
		fxEntries:         make(map[uint64]*auditedFXEntry),
		effectiveFromSeq:  1,
		parsedEffDates:    make(map[uint64]int64),
		requiredEffDates:  make(map[uint64]bool),
		matchedEffDates:   make(map[uint64]bool),
		expectedOutboxSeq: 1,
	}
}

// SetEffectiveDateWatermark configures the lowest sequence number at which v0.2 metadata
// invariants and effective-date bijection are strictly enforced.
func (a *ChainAuditor) SetEffectiveDateWatermark(fromSeq uint64) {
	if fromSeq < 1 {
		fromSeq = 1
	}
	a.effectiveFromSeq = fromSeq
}

// SetOutboxHead configures the expected outbox head sequence and hash for the tenant.
func (a *ChainAuditor) SetOutboxHead(headSeq uint64, headHash [32]byte) {
	a.outboxHeadSeq = headSeq
	a.outboxHeadHash = headHash
}

func (a *ChainAuditor) fail(seq uint64, reason string) error {
	if a.violation == "" {
		a.corruptedSeq = seq
		a.violation = reason
	}
	return fmt.Errorf("%w: %s", ErrIntegrityViolation, reason)
}

func (a *ChainAuditor) Receipt() AuditReceipt {
	currencies := make([]string, 0, len(a.trialByCurr))
	for c := range a.trialByCurr {
		currencies = append(currencies, c)
	}
	slices.Sort(currencies)
	tbs := make([]CurrencyTrialBalance, len(currencies))
	for i, c := range currencies {
		tbs[i] = *a.trialByCurr[c]
	}
	merkleRoot := a.merkleAcc.Root()
	var outboxHeadHex string
	if a.outboxHeadSeq > 0 || a.outboxEventsChecked > 0 {
		outboxHeadHex = hex.EncodeToString(a.outboxHeadHash[:])
	}
	return AuditReceipt{
		TenantID:            a.tenantID,
		Verified:            a.violation == "",
		EntriesChecked:      a.entriesChecked,
		AccountsChecked:     a.accountsChecked,
		ActiveHoldsChecked:  a.holdsChecked,
		HeadSeq:             a.headSeq,
		HeadHash:            hex.EncodeToString(a.headHash[:]),
		MerkleRoot:          hex.EncodeToString(merkleRoot[:]),
		OutboxEventsChecked: a.outboxEventsChecked,
		OutboxHeadSeq:       a.outboxHeadSeq,
		OutboxHeadHash:      outboxHeadHex,
		CorruptedSeq:        a.corruptedSeq,
		ViolationReason:     a.violation,
		TrialBalances:       tbs,
		CheckedAt:           time.Now().UTC(),
	}
}

func (a *ChainAuditor) FeedEntry(
	seq uint64,
	entryID, entryType, idemKey, holdID, currency string,
	committedNs int64,
	metadataJSON []byte,
	prevHash, entryHash []byte,
	legs []Leg,
) error {
	if seq != a.expectedSeq {
		return a.fail(a.expectedSeq, fmt.Sprintf("missing or non-monotonic journal entry: expected seq %d, found %d", a.expectedSeq, seq))
	}
	if len(prevHash) != 32 || !bytes.Equal(prevHash, a.prevHash[:]) {
		return a.fail(seq, fmt.Sprintf("prev_hash mismatch at seq %d", seq))
	}

	switch entryType {
	case EntryTransfer, EntryHoldCapture:
		if len(legs) < 2 {
			return a.fail(seq, fmt.Sprintf("seq %d (%s) has fewer than 2 legs", seq, entryType))
		}
		var sumDeb, sumCred int64
		var err error
		for _, leg := range legs {
			if leg.AmountMinor <= 0 || !leg.Direction.Valid() {
				return a.fail(seq, fmt.Sprintf("seq %d invalid leg amount or direction", seq))
			}
			if leg.Direction == Debit {
				if sumDeb, err = CheckedAddInt64(sumDeb, leg.AmountMinor); err != nil {
					return a.fail(seq, fmt.Sprintf("seq %d debit overflow", seq))
				}
				if a.calcPostedDeb[leg.AccountID], err = CheckedAddInt64(a.calcPostedDeb[leg.AccountID], leg.AmountMinor); err != nil {
					return a.fail(seq, fmt.Sprintf("seq %d account debit overflow", seq))
				}
			} else {
				if sumCred, err = CheckedAddInt64(sumCred, leg.AmountMinor); err != nil {
					return a.fail(seq, fmt.Sprintf("seq %d credit overflow", seq))
				}
				if a.calcPostedCred[leg.AccountID], err = CheckedAddInt64(a.calcPostedCred[leg.AccountID], leg.AmountMinor); err != nil {
					return a.fail(seq, fmt.Sprintf("seq %d account credit overflow", seq))
				}
			}
		}
		if sumDeb != sumCred {
			return a.fail(seq, fmt.Sprintf("seq %d unbalanced: debits=%d credits=%d", seq, sumDeb, sumCred))
		}
	case EntryHoldVoid, EntryHoldExpired:
		if len(legs) != 0 {
			return a.fail(seq, fmt.Sprintf("seq %d (%s) must have 0 postings", seq, entryType))
		}
	default:
		return a.fail(seq, fmt.Sprintf("seq %d unknown entry_type %q", seq, entryType))
	}

	expected := ComputeEntryHash(seq, a.prevHash, entryID, entryType, a.tenantID, idemKey, holdID, currency, committedNs, metadataJSON, legs)
	if len(entryHash) != 32 || !bytes.Equal(entryHash, expected[:]) {
		return a.fail(seq, fmt.Sprintf("entry_hash mismatch at seq %d", seq))
	}

	isFXSrc := strings.HasPrefix(idemKey, FXSourceIdemPrefix)
	isFXDst := strings.HasPrefix(idemKey, FXDestIdemPrefix)
	if isFXSrc || isFXDst {
		if entryType != EntryTransfer {
			return a.fail(seq, fmt.Sprintf("seq %d FX entry has unexpected entry_type %q", seq, entryType))
		}
		terms, hasFX, err := ParseFXMetadata(metadataJSON)
		if !hasFX || err != nil {
			return a.fail(seq, fmt.Sprintf("seq %d FX entry missing or malformed _fx metadata: %v", seq, err))
		}
		if isFXSrc && terms.Side != "source" {
			return a.fail(seq, fmt.Sprintf("seq %d FX source entry has side %q", seq, terms.Side))
		}
		if isFXDst && terms.Side != "dest" {
			return a.fail(seq, fmt.Sprintf("seq %d FX dest entry has side %q", seq, terms.Side))
		}
		a.fxEntries[seq] = &auditedFXEntry{
			seq:           seq,
			idemKey:       idemKey,
			currency:      currency,
			canonicalLegs: CanonicalizeLegs(legs),
			terms:         terms,
		}
	} else if seq >= a.effectiveFromSeq && HasTopLevelMetadataKey(metadataJSON, "_fx") {
		return a.fail(seq, fmt.Sprintf("seq %d non-FX entry illegally carries reserved _fx metadata", seq))
	}

	effNs, hasEff, effErr := ParseEffectiveAtMetadata(metadataJSON)
	if seq >= a.effectiveFromSeq {
		if effErr != nil {
			return a.fail(seq, fmt.Sprintf("seq %d malformed _effective_at metadata: %v", seq, effErr))
		}
		if hasEff {
			a.parsedEffDates[seq] = effNs
			a.requiredEffDates[seq] = true
		}
	} else if hasEff && effErr == nil {
		a.parsedEffDates[seq] = effNs
	}

	a.merkleAcc.AddEntryHash(expected)
	a.prevHash = expected
	a.entriesChecked++
	a.expectedSeq++
	return nil
}
