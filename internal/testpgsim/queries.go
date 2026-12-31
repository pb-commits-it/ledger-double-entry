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
		if strings.Contains(norm, "where e.tenant_id = $1 and e.seq = $2") {
			return t.querySingleJoinedEntry(args[0].(string), args[1].(int64))
		}
		return t.queryJoinedEntries(args[0].(string))

	case strings.HasPrefix(norm, "select seq, prev_hash, entry_hash from journal_entries where tenant_id = $1 and seq <= $2"):
		tID, upTo := args[0].(string), args[1].(int64)
		entries := append([]journalRec(nil), t.working.entries[tID]...)
		slices.SortFunc(entries, func(a, b journalRec) int { return cmp.Compare(a.seq, b.seq) })
		var out [][]any
		for _, e := range entries {
			if e.seq <= upTo {
				out = append(out, []any{e.seq, e.prevHash, e.entryHash})
			}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from ledger_postings p inner join journal_entries e"):
		tID, asOfNs := args[0].(string), args[1].(int64)
		effMap := make(map[int64]int64, len(t.working.effectiveDates[tID]))
		for _, d := range t.working.effectiveDates[tID] {
			effMap[d.entrySeq] = d.effectiveNs
		}
		included := make(map[int64]bool, len(t.working.entries[tID]))
		for _, e := range t.working.entries[tID] {
			ts := e.committedNs
			if effNs, ok := effMap[e.seq]; ok {
				ts = effNs
			}
			if ts <= asOfNs {
				included[e.seq] = true
			}
		}
		var out [][]any
		for _, p := range t.working.postings[tID] {
			if included[p.entrySeq] {
				out = append(out, []any{p.accountID, p.direction, p.amountMinor})
			}
		}
		return t.trackRows(out)

	case strings.HasPrefix(norm, "select account_id, direction, amount_minor from ledger_postings where tenant_id = $1 and entry_seq <= $2"):
		tID, cutSeq := args[0].(string), args[1].(int64)
		var out [][]any
		for _, p := range t.working.postings[tID] {
			if p.entrySeq <= cutSeq {
				out = append(out, []any{p.accountID, p.direction, p.amountMinor})
			}
		}
		return t.trackRows(out)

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

	case strings.Contains(norm, "from outbox_events where tenant_id = $1 and event_seq > $2"):
		tID, afterSeq := args[0].(string), args[1].(int64)
		var filterTypes []string
		var limit int
		if strings.Contains(norm, "event_type = any($3)") {
			filterTypes = args[2].([]string)
			limit = args[3].(int)
		} else {
			limit = args[2].(int)
		}
		list := append([]outboxEventRec(nil), t.working.outboxEvents[tID]...)
		slices.SortFunc(list, func(a, b outboxEventRec) int { return cmp.Compare(a.eventSeq, b.eventSeq) })
		var out [][]any
		for _, r := range list {
			if r.eventSeq <= afterSeq {
				continue
			}
			if len(filterTypes) > 0 && !slices.Contains(filterTypes, r.eventType) {
				continue
			}
			out = append(out, []any{
				r.eventSeq, r.eventID, r.eventType, r.resourceID, r.journalSeq,
				r.payloadJSON, r.prevEventHash, r.eventHash, r.committedNs,
			})
			if len(out) >= limit {
				break
			}
		}
		return t.trackRows(out)

	case strings.Contains(norm, "from outbox_events where tenant_id = $1 order by event_seq asc"):
		tID := args[0].(string)
		list := append([]outboxEventRec(nil), t.working.outboxEvents[tID]...)
		slices.SortFunc(list, func(a, b outboxEventRec) int { return cmp.Compare(a.eventSeq, b.eventSeq) })
		out := make([][]any, len(list))
		for i, r := range list {
			out[i] = []any{
				r.eventSeq, r.eventID, r.eventType, r.resourceID, r.journalSeq,
				r.payloadJSON, r.prevEventHash, r.eventHash, r.committedNs,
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

func (t *simTx) querySingleJoinedEntry(tID string, seq int64) (pgx.Rows, error) {
	var target *journalRec
	for i := range t.working.entries[tID] {
		if t.working.entries[tID][i].seq == seq {
			e := t.working.entries[tID][i]
			target = &e
			break
		}
	}
	if target == nil {
		return t.trackRows(nil)
	}
	var legs []postingRec
	for _, p := range t.working.postings[tID] {
		if p.entrySeq == seq {
			legs = append(legs, p)
		}
	}
	slices.SortFunc(legs, func(a, b postingRec) int { return cmp.Compare(a.legIndex, b.legIndex) })
	if len(legs) == 0 {
		return t.trackRows([][]any{{target.seq, target.entryID, target.entryType, target.idemKey, target.holdID, target.currency, target.metadataJSON, target.committedNs, target.prevHash, target.entryHash, nil, nil, nil}})
	}
	out := make([][]any, len(legs))
	for i, p := range legs {
		out[i] = []any{target.seq, target.entryID, target.entryType, target.idemKey, target.holdID, target.currency, target.metadataJSON, target.committedNs, target.prevHash, target.entryHash, p.accountID, p.direction, p.amountMinor}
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
	case strings.HasPrefix(norm, "select entry_id, seq from journal_entries where tenant_id = $1"):
		tID, idem, entryID := args[0].(string), args[1].(string), args[2].(string)
		for _, e := range t.working.entries[tID] {
			if e.idemKey == idem || e.entryID == entryID {
				return &simRow{vals: []any{e.entryID, e.seq}}
			}
		}
		return &simRow{err: pgx.ErrNoRows}

	case strings.HasPrefix(norm, "select committed_ns from journal_entries where tenant_id = $1 and seq = $2"):
		tID, seq := args[0].(string), args[1].(int64)
		for _, e := range t.working.entries[tID] {
			if e.seq == seq {
				return &simRow{vals: []any{e.committedNs}}
			}
		}
		return &simRow{err: pgx.ErrNoRows}

	case strings.HasPrefix(norm, "select entry_hash from journal_entries where tenant_id = $1 and seq = $2"):
		tID, seq := args[0].(string), args[1].(int64)
		for _, e := range t.working.entries[tID] {
			if e.seq == seq {
				return &simRow{vals: []any{e.entryHash}}
			}
		}
		return &simRow{err: pgx.ErrNoRows}

	case strings.HasPrefix(norm, "select coalesce(min(seq) - 1, $3) from journal_entries where tenant_id = $1 and committed_ns > $2"):
		tID, asOfNs, fallback := args[0].(string), args[1].(int64), args[2].(int64)
		var minSeq int64
		for _, e := range t.working.entries[tID] {
			if e.committedNs > asOfNs && (minSeq == 0 || e.seq < minSeq) {
				minSeq = e.seq
			}
		}
		if minSeq == 0 {
			return &simRow{vals: []any{fallback}}
		}
		return &simRow{vals: []any{minSeq - 1}}

	case strings.HasPrefix(norm, "select count(*) from journal_entries e left join journal_entry_effective_dates d"):
		tID, asOfNs := args[0].(string), args[1].(int64)
		effMap := make(map[int64]int64, len(t.working.effectiveDates[tID]))
		for _, d := range t.working.effectiveDates[tID] {
			effMap[d.entrySeq] = d.effectiveNs
		}
		var cnt int64
		for _, e := range t.working.entries[tID] {
			ts := e.committedNs
			if effNs, ok := effMap[e.seq]; ok {
				ts = effNs
			}
			if ts <= asOfNs {
				cnt++
			}
		}
		return &simRow{vals: []any{cnt}}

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

	case strings.Contains(norm, "from tenant_outbox_heads where tenant_id = $1"):
		if strings.Contains(norm, "for update") && t.pool.opts.EnforceByteLockOrder {
			if t.lockStage > 4 {
				return &simRow{err: pgDeadlockDetected("invalid lock stage before tenant_outbox_heads")}
			}
			t.lockStage = 4
		}
		rec, ok := t.working.outboxHeads[args[0].(string)]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		if strings.Contains(norm, "select last_event_seq, last_event_hash") {
			return &simRow{vals: []any{rec.lastEventSeq, rec.lastEventHash[:]}}
		}
		return &simRow{vals: []any{rec.lastEventSeq}}

	case strings.Contains(norm, "from outbox_consumers where tenant_id = $1 and consumer_id = $2"):
		rec, ok := t.working.outboxConsumers[key2(args[0].(string), args[1].(string))]
		if !ok {
			return &simRow{err: pgx.ErrNoRows}
		}
		if strings.Contains(norm, "select last_acked_seq, updated_ns") {
			return &simRow{vals: []any{rec.lastAckedSeq, rec.updatedNs}}
		}
		return &simRow{vals: []any{rec.lastAckedSeq}}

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
		if strings.HasPrefix(norm, "select status from scheduled_entries") {
			return &simRow{vals: []any{sr.status}}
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
