package testpgsim

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (t *simTx) trackRows(rows [][]any) (pgx.Rows, error) {
	sr := &simRows{rows: rows}
	t.openRows = sr
	return sr, nil
}

func (t *simTx) Query(ctx context.Context, sqlStr string, args ...any) (pgx.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.checkConnNotBusy(); err != nil {
		return nil, err
	}
	norm := normalizeSQL(sqlStr)
	switch {
	case strings.Contains(norm, "from accounts where tenant_id = $1 and account_id = any($2)"):
		if t.pool.opts.EnforceByteLockOrder {
			if !strings.Contains(norm, `order by account_id collate "c" asc`) || !strings.Contains(norm, "for update") {
				return nil, pgDeadlockDetected("missing ORDER BY account_id COLLATE \"C\" ASC FOR UPDATE")
			}
			if t.lockStage > 1 {
				return nil, pgDeadlockDetected("accounts locked after holds or tenant_heads")
			}
			t.lockStage = 1
		}
		tID := args[0].(string)
		ids := args[1].([]string)
		if t.pool.opts.EnforceByteLockOrder {
			if err := enforceSortedIDs(ids); err != nil {
				return nil, err
			}
		}
		sorted := append([]string(nil), ids...)
		slices.Sort(sorted)
		var out [][]any
		for _, id := range sorted {
			if rec, ok := t.working.accounts[key2(tID, id)]; ok {
				out = append(out, []any{
					rec.accountID, rec.currency, rec.normalSide, rec.enforceNonNeg,
					rec.postedDebits, rec.postedCredits, rec.pendingDebits, rec.pendingCredits,
				})
			}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from holds where status = $1 and tenant_id = $2 and expires_ns <= $3"):
		status, tID, asOfNs, limit := args[0].(string), args[1].(string), args[2].(int64), args[3].(int)
		return t.queryExpiringHolds(status, tID, asOfNs, limit)

	case strings.Contains(norm, "from holds where status = $1 and expires_ns <= $2"):
		status, asOfNs, limit := args[0].(string), args[1].(int64), args[2].(int)
		return t.queryExpiringHolds(status, "", asOfNs, limit)

	case strings.Contains(norm, "from journal_entries e left join ledger_postings p"):
		return t.queryJoinedEntries(args[0].(string))

	case strings.Contains(norm, "from fx_conversions where tenant_id = $1"):
		tID := args[0].(string)
		list := append([]fxConvRec(nil), t.working.fxConversions[tID]...)
		slices.SortFunc(list, func(a, b fxConvRec) int { return cmp.Compare(a.sourceEntrySeq, b.sourceEntrySeq) })
		out := make([][]any, len(list))
		for i, r := range list {
			out[i] = []any{
				r.conversionID, r.idemKey, r.sourceEntrySeq, r.destEntrySeq,
				r.sourceAccountID, r.sourceClearingAccountID, r.feeAccountID,
				r.destClearingAccountID, r.destAccountID, r.roundingAccountID,
				r.sourceCurrency, r.destCurrency,
				r.sourceAmountMinor, r.feeMinor, r.netSourceMinor,
				r.baseDestMinor, r.roundingDeltaMinor, r.destAmountMinor,
				r.rateNum, r.rateDen, r.remainderNum, r.roundingMode, r.committedNs,
			}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from journal_entry_effective_dates where tenant_id = $1"):
		tID := args[0].(string)
		list := append([]effectiveDateRec(nil), t.working.effectiveDates[tID]...)
		slices.SortFunc(list, func(a, b effectiveDateRec) int { return cmp.Compare(a.entrySeq, b.entrySeq) })
		out := make([][]any, len(list))
		for i, r := range list {
			out[i] = []any{r.entrySeq, r.effectiveNs}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from scheduled_entries where status = $1 and tenant_id = $2 and effective_ns <= $3"):
		return t.queryDueScheduled(args[0].(string), args[1].(string), args[2].(int64), args[3].(int))

	case strings.Contains(norm, "from scheduled_entries where status = $1 and effective_ns <= $2"):
		return t.queryDueScheduled(args[0].(string), "", args[1].(int64), args[2].(int))

	case strings.Contains(norm, "from holds where tenant_id = $1 and status = $2"):
		tID, st := args[0].(string), args[1].(string)
		var out [][]any
		for _, hr := range t.working.holds {
			if hr.tenantID == tID && hr.status == st {
				out = append(out, []any{hr.debitAccountID, hr.creditAccountID, hr.amountMinor})
			}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from accounts where tenant_id = $1 order by account_id"):
		tID := args[0].(string)
		var list []accountRec
		for k, rec := range t.working.accounts {
			if strings.HasPrefix(k, tID+"\x00") {
				list = append(list, rec)
			}
		}
		slices.SortFunc(list, func(a, b accountRec) int { return cmp.Compare(a.accountID, b.accountID) })
		out := make([][]any, len(list))
		for i, r := range list {
			out[i] = []any{
				r.accountID, r.currency, r.normalSide, r.enforceNonNeg,
				r.postedDebits, r.postedCredits, r.pendingDebits, r.pendingCredits,
			}
		}
		return t.trackRows(out)
	}
	return nil, fmt.Errorf("unsupported query SQL: %s", norm)
}

func (t *simTx) queryExpiringHolds(status, filterTenant string, asOfNs int64, limit int) (pgx.Rows, error) {
	var matches []holdRec
	for _, hr := range t.working.holds {
		if hr.status == status && hr.expiresNs <= asOfNs && (filterTenant == "" || hr.tenantID == filterTenant) {
			matches = append(matches, hr)
		}
	}
	slices.SortFunc(matches, func(a, b holdRec) int {
		if c := cmp.Compare(a.expiresNs, b.expiresNs); c != 0 {
			return c
		}
		return cmp.Or(cmp.Compare(a.tenantID, b.tenantID), cmp.Compare(a.holdID, b.holdID))
	})
	if len(matches) > limit {
		matches = matches[:limit]
	}
	out := make([][]any, len(matches))
	for i, m := range matches {
		out[i] = []any{m.tenantID, m.holdID}
	}
	return t.trackRows(out)
}

func (t *simTx) queryDueScheduled(status, filterTenant string, asOfNs int64, limit int) (pgx.Rows, error) {
	var matches []scheduledRec
	for _, sr := range t.working.scheduled {
		if sr.status == status && sr.effectiveNs <= asOfNs && (filterTenant == "" || sr.tenantID == filterTenant) {
			matches = append(matches, sr)
		}
	}
	slices.SortFunc(matches, func(a, b scheduledRec) int {
		if c := cmp.Compare(a.effectiveNs, b.effectiveNs); c != 0 {
			return c
		}
		return cmp.Or(cmp.Compare(a.tenantID, b.tenantID), cmp.Compare(a.scheduleID, b.scheduleID))
	})
	if len(matches) > limit {
		matches = matches[:limit]
	}
	out := make([][]any, len(matches))
	for i, m := range matches {
		out[i] = []any{m.tenantID, m.scheduleID, m.legsJSON}
	}
	return t.trackRows(out)
}

func (t *simTx) queryJoinedEntries(tID string) (pgx.Rows, error) {
	entries := append([]journalRec(nil), t.working.entries[tID]...)
	slices.SortFunc(entries, func(a, b journalRec) int { return cmp.Compare(a.seq, b.seq) })
	postings := append([]postingRec(nil), t.working.postings[tID]...)
	slices.SortFunc(postings, func(a, b postingRec) int {
		return cmp.Or(cmp.Compare(a.entrySeq, b.entrySeq), cmp.Compare(a.legIndex, b.legIndex))
	})
	bySeq := make(map[int64][]postingRec, len(entries))
	for _, p := range postings {
		bySeq[p.entrySeq] = append(bySeq[p.entrySeq], p)
	}
	var out [][]any
	for _, e := range entries {
		legs := bySeq[e.seq]
		if len(legs) == 0 {
			out = append(out, []any{e.seq, e.entryID, e.entryType, e.idemKey, e.holdID, e.currency, e.metadataJSON, e.committedNs, e.prevHash, e.entryHash, nil, nil, nil})
			continue
		}
		for _, p := range legs {
			out = append(out, []any{e.seq, e.entryID, e.entryType, e.idemKey, e.holdID, e.currency, e.metadataJSON, e.committedNs, e.prevHash, e.entryHash, p.accountID, p.direction, p.amountMinor})
		}
	}
	return t.trackRows(out)
}

func (t *simTx) QueryRow(ctx context.Context, sqlStr string, args ...any) pgx.Row {
	if err := ctx.Err(); err != nil {
		return &simRow{err: err}
	}
	if err := t.checkConnNotBusy(); err != nil {
		return &simRow{err: err}
	}
	norm := normalizeSQL(sqlStr)
	switch {
	case strings.Contains(norm, "select coalesce(min(p.entry_seq), 0)"):
		tID := args[0].(string)
		known := make(map[int64]bool, len(t.working.entries[tID]))
		for _, e := range t.working.entries[tID] {
			known[e.seq] = true
		}
		var minOrphan int64
		for _, p := range t.working.postings[tID] {
			if !known[p.entrySeq] && (minOrphan == 0 || p.entrySeq < minOrphan) {
				minOrphan = p.entrySeq
			}
		}
		return &simRow{vals: []any{minOrphan}}

	case strings.Contains(norm, "from idempotency_keys where tenant_id = $1 and idem_key = $2"):
		k := key2(args[0].(string), args[1].(string))
		if rec, ok := t.addedIdems[k]; ok {
			return &simRow{vals: []any{rec.requestHash, rec.responseJSON}}
		}
		rec, ok := t.working.idems[k]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		return &simRow{vals: []any{rec.requestHash, rec.responseJSON}}

	case strings.Contains(norm, "from tenant_heads where tenant_id = $1"):
		if strings.Contains(norm, "for update") && t.pool.opts.EnforceByteLockOrder {
			if t.lockStage > 3 {
				return &simRow{err: pgDeadlockDetected("invalid lock stage before tenant_heads")}
			}
			t.lockStage = 3
		}
		rec, ok := t.working.heads[args[0].(string)]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		return &simRow{vals: []any{rec.lastSeq, rec.lastHash[:]}}

	case strings.Contains(norm, "from accounts where tenant_id = $1 and account_id = $2"):
		rec, ok := t.working.accounts[key2(args[0].(string), args[1].(string))]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		return &simRow{vals: []any{rec.currency, rec.normalSide, rec.enforceNonNeg, rec.postedDebits, rec.postedCredits, rec.pendingDebits, rec.pendingCredits}}

	case strings.Contains(norm, "from tenant_schema_watermarks where tenant_id = $1"):
		wm, ok := t.working.schemaWatermarks[args[0].(string)]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		return &simRow{vals: []any{wm}}

	case strings.Contains(norm, "from scheduled_entries where tenant_id = $1 and schedule_id = $2"):
		if strings.Contains(norm, "for update") && t.pool.opts.EnforceByteLockOrder {
			if t.lockStage > 2 {
				return &simRow{err: pgDeadlockDetected("scheduled_entries FOR UPDATE must occur at lock stage <= 2")}
			}
			t.lockStage = 2
		}
		sr, ok := t.working.scheduled[key2(args[0].(string), args[1].(string))]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		if strings.Contains(norm, "select currency, legs_json, metadata_json, effective_ns, status") {
			return &simRow{vals: []any{sr.currency, sr.legsJSON, sr.metadataJSON, sr.effectiveNs, sr.status}}
		}
		return &simRow{vals: []any{
			sr.idemKey, sr.currency, sr.legsJSON, sr.metadataJSON, sr.effectiveNs, sr.status,
			sr.postedEntryID, sr.postedEntrySeq, sr.failureReason, sr.createdNs, sr.updatedNs,
		}}

	case strings.Contains(norm, "from holds where tenant_id = $1 and hold_id = $2"):
		if strings.Contains(norm, "for update") && t.pool.opts.EnforceByteLockOrder {
			if t.lockStage < 1 || t.lockStage > 2 {
				return &simRow{err: pgDeadlockDetected("holds FOR UPDATE must occur strictly after accounts lock and before tenant_heads lock")}
			}
			t.lockStage = 2
		}
		hr, ok := t.working.holds[key2(args[0].(string), args[1].(string))]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		return &simRow{vals: []any{hr.holdID, hr.debitAccountID, hr.creditAccountID, hr.currency, hr.amountMinor, hr.status, hr.expiresNs}}
	}
	return &simRow{err: fmt.Errorf("unsupported queryrow SQL: %s", norm)}
}
