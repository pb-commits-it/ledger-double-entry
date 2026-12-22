package testpgsim

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (t *simTx) Query(ctx context.Context, sqlStr string, args ...any) (pgx.Rows, error) {
	if err := ctx.Err(); err != nil {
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
		return &simRows{rows: out}, nil

	case strings.Contains(norm, "from holds where status = $1 and expires_ns <= $2"):
		status := args[0].(string)
		asOfNs := args[1].(int64)
		limit := args[2].(int)
		var matches []holdRec
		for _, hr := range t.working.holds {
			if hr.status == status && hr.expiresNs <= asOfNs {
				matches = append(matches, hr)
			}
		}
		slices.SortFunc(matches, func(a, b holdRec) int {
			if c := cmp.Compare(a.expiresNs, b.expiresNs); c != 0 {
				return c
			}
			if c := cmp.Compare(a.tenantID, b.tenantID); c != 0 {
				return c
			}
			return cmp.Compare(a.holdID, b.holdID)
		})
		if len(matches) > limit {
			matches = matches[:limit]
		}
		out := make([][]any, len(matches))
		for i, m := range matches {
			out[i] = []any{m.tenantID, m.holdID}
		}
		return &simRows{rows: out}, nil

	case strings.Contains(norm, "from journal_entries where tenant_id = $1 order by seq asc"):
		tID := args[0].(string)
		list := append([]journalRec(nil), t.working.entries[tID]...)
		slices.SortFunc(list, func(a, b journalRec) int { return cmp.Compare(a.seq, b.seq) })
		out := make([][]any, len(list))
		for i, e := range list {
			out[i] = []any{e.seq, e.entryType, e.idemKey, e.currency, e.committedNs, e.prevHash, e.entryHash}
		}
		return &simRows{rows: out}, nil

	case strings.Contains(norm, "from ledger_postings where tenant_id = $1 order by entry_seq asc, leg_index asc"):
		tID := args[0].(string)
		list := append([]postingRec(nil), t.working.postings[tID]...)
		slices.SortFunc(list, func(a, b postingRec) int {
			if c := cmp.Compare(a.entrySeq, b.entrySeq); c != 0 {
				return c
			}
			return cmp.Compare(a.legIndex, b.legIndex)
		})
		out := make([][]any, len(list))
		for i, p := range list {
			out[i] = []any{p.entrySeq, p.accountID, p.direction, p.amountMinor}
		}
		return &simRows{rows: out}, nil

	case strings.Contains(norm, "from holds where tenant_id = $1 and status = $2"):
		tID, st := args[0].(string), args[1].(string)
		var out [][]any
		for _, hr := range t.working.holds {
			if hr.tenantID == tID && hr.status == st {
				out = append(out, []any{hr.debitAccountID, hr.creditAccountID, hr.amountMinor})
			}
		}
		return &simRows{rows: out}, nil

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
		return &simRows{rows: out}, nil
	}
	return nil, fmt.Errorf("unsupported query SQL: %s", norm)
}

func (t *simTx) QueryRow(ctx context.Context, sqlStr string, args ...any) pgx.Row {
	if err := ctx.Err(); err != nil {
		return &simRow{err: err}
	}
	norm := normalizeSQL(sqlStr)
	switch {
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
		return &simRow{vals: []any{
			rec.currency, rec.normalSide, rec.enforceNonNeg,
			rec.postedDebits, rec.postedCredits, rec.pendingDebits, rec.pendingCredits,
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
		return &simRow{vals: []any{
			hr.holdID, hr.debitAccountID, hr.creditAccountID, hr.currency, hr.amountMinor, hr.status, hr.expiresNs,
		}}
	}
	return &simRow{err: fmt.Errorf("unsupported queryrow SQL: %s", norm)}
}
