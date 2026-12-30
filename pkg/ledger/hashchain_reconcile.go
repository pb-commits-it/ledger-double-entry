package ledger

import (
	"bytes"
	"fmt"
	"math/big"
	"slices"
)

func (a *ChainAuditor) FinishEntryStream(hasOrphanPosting bool, orphanSeq uint64) error {
	if hasOrphanPosting {
		return a.fail(orphanSeq, fmt.Sprintf("orphan posting found for missing journal seq %d", orphanSeq))
	}
	if a.entriesChecked != a.headSeq {
		missingSeq := a.entriesChecked + 1
		if a.entriesChecked > a.headSeq {
			missingSeq = a.entriesChecked
		}
		return a.fail(missingSeq, fmt.Sprintf("chain length mismatch: scanned %d entries, tenant head expects %d", a.entriesChecked, a.headSeq))
	}
	if a.prevHash != a.headHash {
		return a.fail(a.headSeq, "tenant head_hash does not match final entry_hash")
	}
	return nil
}

func (a *ChainAuditor) FeedActiveHold(debitAcct, creditAcct string, amountMinor int64) error {
	if amountMinor <= 0 {
		return a.fail(0, "active hold has non-positive amount_minor")
	}
	var err error
	if a.calcPendDeb[debitAcct], err = CheckedAddInt64(a.calcPendDeb[debitAcct], amountMinor); err != nil {
		return a.fail(0, "pending debit overflow")
	}
	if a.calcPendCred[creditAcct], err = CheckedAddInt64(a.calcPendCred[creditAcct], amountMinor); err != nil {
		return a.fail(0, "pending credit overflow")
	}
	a.holdsChecked++
	return nil
}

func (a *ChainAuditor) FeedAccount(
	accountID, currency string,
	normalSide NormalSide,
	enforceNonNeg bool,
	postedDebits, postedCredits, pendingDebits, pendingCredits int64,
) error {
	a.seenAccounts[accountID] = true
	a.accountsChecked++

	if postedDebits != a.calcPostedDeb[accountID] || postedCredits != a.calcPostedCred[accountID] {
		return a.fail(0, fmt.Sprintf(
			"account %s posted balance drift: stored=(%d,%d) postings=(%d,%d)",
			accountID, postedDebits, postedCredits, a.calcPostedDeb[accountID], a.calcPostedCred[accountID],
		))
	}
	if pendingDebits != a.calcPendDeb[accountID] || pendingCredits != a.calcPendCred[accountID] {
		return a.fail(0, fmt.Sprintf(
			"account %s pending hold drift: stored=(%d,%d) active_holds=(%d,%d)",
			accountID, pendingDebits, pendingCredits, a.calcPendDeb[accountID], a.calcPendCred[accountID],
		))
	}
	bal, err := ComputeAccountBalance(
		a.tenantID, accountID, currency, normalSide, enforceNonNeg,
		postedDebits, postedCredits, pendingDebits, pendingCredits,
	)
	if err != nil {
		return a.fail(0, fmt.Sprintf("account %s balance error: %v", accountID, err))
	}
	if enforceNonNeg && bal.Available < 0 {
		return a.fail(0, fmt.Sprintf("account %s violated non-negative guard: available=%d", accountID, bal.Available))
	}

	tb := a.trialByCurr[currency]
	if tb == nil {
		tb = &CurrencyTrialBalance{Currency: currency}
		a.trialByCurr[currency] = tb
	}
	if tb.PostedDebits, err = CheckedAddInt64(tb.PostedDebits, postedDebits); err != nil {
		return a.fail(0, "trial balance posted debit overflow")
	}
	if tb.PostedCredits, err = CheckedAddInt64(tb.PostedCredits, postedCredits); err != nil {
		return a.fail(0, "trial balance posted credit overflow")
	}
	if tb.PendingDebits, err = CheckedAddInt64(tb.PendingDebits, pendingDebits); err != nil {
		return a.fail(0, "trial balance pending debit overflow")
	}
	if tb.PendingCredits, err = CheckedAddInt64(tb.PendingCredits, pendingCredits); err != nil {
		return a.fail(0, "trial balance pending credit overflow")
	}
	return nil
}

func fxTermsMatchRow(terms FXTerms, row FXConversionRow, wantSide string) bool {
	return terms.ConversionID == row.ConversionID &&
		terms.Side == wantSide &&
		terms.SourceAccountID == row.SourceAccountID &&
		terms.SourceClearingAccountID == row.SourceClearingAccountID &&
		terms.FeeAccountID == row.FeeAccountID &&
		terms.DestClearingAccountID == row.DestClearingAccountID &&
		terms.DestAccountID == row.DestAccountID &&
		terms.RoundingAccountID == row.RoundingAccountID &&
		terms.SourceCurrency == row.SourceCurrency &&
		terms.DestCurrency == row.DestCurrency &&
		terms.SourceAmountMinor == row.SourceAmountMinor &&
		terms.FeeMinor == row.FeeMinor &&
		terms.NetSourceMinor == row.NetSourceMinor &&
		terms.BaseDestMinor == row.BaseDestMinor &&
		terms.RoundingDeltaMinor == row.RoundingDeltaMinor &&
		terms.DestAmountMinor == row.DestAmountMinor &&
		terms.RateNum == row.RateNum &&
		terms.RateDen == row.RateDen &&
		terms.RemainderNum == row.RemainderNum &&
		terms.RoundingMode == row.RoundingMode
}

func (a *ChainAuditor) FeedFXConversion(row FXConversionRow) error {
	if row.DestEntrySeq != row.SourceEntrySeq+1 {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s non-consecutive seq pair (%d, %d)", row.ConversionID, row.SourceEntrySeq, row.DestEntrySeq))
	}
	src, okSrc := a.fxEntries[row.SourceEntrySeq]
	dst, okDst := a.fxEntries[row.DestEntrySeq]
	if !okSrc || !okDst {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s references missing FX journal entry pair (%d, %d)", row.ConversionID, row.SourceEntrySeq, row.DestEntrySeq))
	}
	if src.matched || dst.matched {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("duplicate fx_conversions row for seq pair (%d, %d)", row.SourceEntrySeq, row.DestEntrySeq))
	}
	if src.idemKey != FXSourceIdemPrefix+row.IdempotencyKey || dst.idemKey != FXDestIdemPrefix+row.IdempotencyKey {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s idempotency key mismatch against journal entries", row.ConversionID))
	}
	if row.SourceCurrency == row.DestCurrency || src.currency != row.SourceCurrency || dst.currency != row.DestCurrency {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s currency mismatch against journal entries", row.ConversionID))
	}
	if !fxTermsMatchRow(src.terms, row, "source") || !fxTermsMatchRow(dst.terms, row, "dest") {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s row does not match hash-committed _fx metadata", row.ConversionID))
	}

	if row.SourceAmountMinor <= 0 || row.FeeMinor < 0 || row.FeeMinor >= row.SourceAmountMinor {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s invalid source or fee amount", row.ConversionID))
	}
	if (row.FeeMinor == 0 && row.FeeAccountID != "") || (row.FeeMinor > 0 && row.FeeAccountID == "") {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s fee account inconsistency", row.ConversionID))
	}
	if row.NetSourceMinor != row.SourceAmountMinor-row.FeeMinor {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s net_source_minor mismatch", row.ConversionID))
	}
	if row.RateNum <= 0 || row.RateDen <= 0 || row.RemainderNum < 0 || row.RemainderNum >= row.RateDen {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s invalid rate or remainder", row.ConversionID))
	}

	lhs := new(big.Int).Mul(big.NewInt(row.NetSourceMinor), big.NewInt(row.RateNum))
	rhs := new(big.Int).Mul(big.NewInt(row.BaseDestMinor), big.NewInt(row.RateDen))
	rhs.Add(rhs, big.NewInt(row.RemainderNum))
	if lhs.Cmp(rhs) != 0 {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s rational conservation identity violated", row.ConversionID))
	}
	sumDest, err := CheckedAddInt64(row.BaseDestMinor, row.RoundingDeltaMinor)
	if err != nil || sumDest != row.DestAmountMinor {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s dest amount conservation violated", row.ConversionID))
	}
	quote, err := ComputeFXQuote(row.NetSourceMinor, row.RateNum, row.RateDen, row.RoundingMode)
	if err != nil ||
		quote.BaseDestMinor != row.BaseDestMinor ||
		quote.RoundingDeltaMinor != row.RoundingDeltaMinor ||
		quote.DestAmountMinor != row.DestAmountMinor ||
		quote.RemainderNum != row.RemainderNum {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s quote recomputation mismatch", row.ConversionID))
	}

	wantSrcLegs, wantDstLegs := BuildFXLegs(FXConvertCommand{
		SourceAccountID:         row.SourceAccountID,
		SourceClearingAccountID: row.SourceClearingAccountID,
		FeeAccountID:            row.FeeAccountID,
		DestClearingAccountID:   row.DestClearingAccountID,
		DestAccountID:           row.DestAccountID,
		RoundingAccountID:       row.RoundingAccountID,
		SourceAmountMinor:       row.SourceAmountMinor,
		FeeMinor:                row.FeeMinor,
	}, quote)
	if !slices.Equal(src.canonicalLegs, CanonicalizeLegs(wantSrcLegs)) {
		return a.fail(row.SourceEntrySeq, fmt.Sprintf("fx conversion %s source entry postings mismatch", row.ConversionID))
	}
	if !slices.Equal(dst.canonicalLegs, CanonicalizeLegs(wantDstLegs)) {
		return a.fail(row.DestEntrySeq, fmt.Sprintf("fx conversion %s dest entry postings mismatch", row.ConversionID))
	}

	src.matched = true
	dst.matched = true
	return nil
}

func (a *ChainAuditor) FeedEffectiveDate(entrySeq uint64, effectiveNs int64) error {
	wantNs, ok := a.parsedEffDates[entrySeq]
	if !ok {
		return a.fail(entrySeq, fmt.Sprintf("effective date row at seq %d has no matching hash-committed _effective_at metadata", entrySeq))
	}
	if a.matchedEffDates[entrySeq] {
		return a.fail(entrySeq, fmt.Sprintf("duplicate journal_entry_effective_dates row at seq %d", entrySeq))
	}
	if effectiveNs != wantNs {
		return a.fail(entrySeq, fmt.Sprintf("effective date mismatch at seq %d: row=%d metadata=%d", entrySeq, effectiveNs, wantNs))
	}
	a.matchedEffDates[entrySeq] = true
	return nil
}

func (a *ChainAuditor) FeedOutboxEvent(ev OutboxEventRow) error {
	if ev.EventSeq != a.expectedOutboxSeq {
		return a.fail(a.expectedOutboxSeq, fmt.Sprintf("outbox sequence gap or non-monotonic event: expected %d got %d", a.expectedOutboxSeq, ev.EventSeq))
	}
	if !IsValidOutboxEventType(ev.EventType) {
		return a.fail(ev.EventSeq, fmt.Sprintf("outbox event %d has unknown event_type %q", ev.EventSeq, ev.EventType))
	}
	if len(ev.PrevEventHash) != 32 || !bytes.Equal(ev.PrevEventHash, a.prevOutboxHash[:]) {
		return a.fail(ev.EventSeq, fmt.Sprintf("outbox prev_event_hash mismatch at event_seq %d", ev.EventSeq))
	}
	expected := ComputeOutboxEventHash(
		ev.EventSeq, a.prevOutboxHash, ev.EventID, a.tenantID, ev.EventType, ev.ResourceID,
		ev.JournalSeq, ev.CommittedNs, ev.PayloadJSON,
	)
	if len(ev.EventHash) != 32 || !bytes.Equal(ev.EventHash, expected[:]) {
		return a.fail(ev.EventSeq, fmt.Sprintf("outbox event_hash mismatch at event_seq %d", ev.EventSeq))
	}
	if ev.JournalSeq > 0 {
		if ev.JournalSeq > a.headSeq {
			return a.fail(ev.JournalSeq, fmt.Sprintf("outbox event %d references missing journal_seq %d (head_seq=%d)", ev.EventSeq, ev.JournalSeq, a.headSeq))
		}
		if a.minOutboxJournalSeq == 0 || ev.JournalSeq < a.minOutboxJournalSeq {
			a.minOutboxJournalSeq = ev.JournalSeq
		}
	}
	a.prevOutboxHash = expected
	a.outboxEventsChecked++
	a.expectedOutboxSeq++
	return nil
}

func (a *ChainAuditor) FinishOutboxStream() error {
	if a.outboxEventsChecked != a.outboxHeadSeq {
		missing := a.outboxEventsChecked + 1
		if a.outboxEventsChecked > a.outboxHeadSeq {
			missing = a.outboxEventsChecked
		}
		return a.fail(missing, fmt.Sprintf("outbox length mismatch: scanned %d events, head expects %d", a.outboxEventsChecked, a.outboxHeadSeq))
	}
	if a.prevOutboxHash != a.outboxHeadHash {
		return a.fail(a.outboxHeadSeq, "tenant_outbox_heads.last_event_hash does not match final outbox event_hash")
	}
	if a.minOutboxJournalSeq > 0 && a.effectiveFromSeq > a.minOutboxJournalSeq {
		return a.fail(a.minOutboxJournalSeq, fmt.Sprintf("effective-date watermark %d exceeds earliest hash-chained outbox journal_seq %d", a.effectiveFromSeq, a.minOutboxJournalSeq))
	}
	return nil
}

func (a *ChainAuditor) Finalize() (AuditReceipt, error) {
	if len(a.requiredEffDates) > 0 {
		effSeqs := make([]uint64, 0, len(a.requiredEffDates))
		for seq := range a.requiredEffDates {
			effSeqs = append(effSeqs, seq)
		}
		slices.Sort(effSeqs)
		for _, seq := range effSeqs {
			if !a.matchedEffDates[seq] {
				err := a.fail(seq, fmt.Sprintf("missing journal_entry_effective_dates row for effective-dated entry at seq %d", seq))
				return a.Receipt(), err
			}
		}
	}
	if len(a.fxEntries) > 0 {
		fxSeqs := make([]uint64, 0, len(a.fxEntries))
		for seq := range a.fxEntries {
			fxSeqs = append(fxSeqs, seq)
		}
		slices.Sort(fxSeqs)
		for _, seq := range fxSeqs {
			if !a.fxEntries[seq].matched {
				err := a.fail(seq, fmt.Sprintf("unmatched FX journal entry at seq %d missing fx_conversions audit row", seq))
				return a.Receipt(), err
			}
		}
	}
	for acct := range a.calcPostedDeb {
		if !a.seenAccounts[acct] {
			err := a.fail(0, fmt.Sprintf("postings reference missing account %s", acct))
			return a.Receipt(), err
		}
	}
	for acct := range a.calcPostedCred {
		if !a.seenAccounts[acct] {
			err := a.fail(0, fmt.Sprintf("postings reference missing account %s", acct))
			return a.Receipt(), err
		}
	}
	for _, tb := range a.trialByCurr {
		if tb.PostedDebits != tb.PostedCredits {
			err := a.fail(0, fmt.Sprintf("currency %s posted trial balance drift: debits=%d credits=%d", tb.Currency, tb.PostedDebits, tb.PostedCredits))
			return a.Receipt(), err
		}
		if tb.PendingDebits != tb.PendingCredits {
			err := a.fail(0, fmt.Sprintf("currency %s pending trial balance drift: debits=%d credits=%d", tb.Currency, tb.PendingDebits, tb.PendingCredits))
			return a.Receipt(), err
		}
	}
	return a.Receipt(), nil
}
