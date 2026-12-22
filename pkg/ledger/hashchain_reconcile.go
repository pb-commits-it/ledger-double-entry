package ledger

import "fmt"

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

func (a *ChainAuditor) Finalize() (AuditReceipt, error) {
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
