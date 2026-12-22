package testpgsim

import (
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

func (t *simTx) execInsertJournal(args []any) (pgconn.CommandTag, error) {
	tID := args[0].(string)
	idem := args[4].(string)
	for _, existing := range t.working.entries[tID] {
		if existing.idemKey == idem {
			return pgconn.CommandTag{}, pgUniqueViolation("journal_entries_tenant_id_idempotency_key_key")
		}
	}
	prev := append([]byte(nil), args[9].([]byte)...)
	curr := append([]byte(nil), args[10].([]byte)...)
	t.working.entries[tID] = append(t.working.entries[tID], journalRec{
		tenantID: tID, seq: args[1].(int64), entryID: args[2].(string),
		entryType: args[3].(string), idemKey: idem, holdID: args[5].(string),
		currency: args[6].(string), metadataJSON: args[7].(string),
		committedNs: args[8].(int64), prevHash: prev, entryHash: curr,
	})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execInsertPosting(args []any) (pgconn.CommandTag, error) {
	tID := args[0].(string)
	t.working.postings[tID] = append(t.working.postings[tID], postingRec{
		tenantID: tID, entrySeq: args[1].(int64), legIndex: args[2].(int),
		entryID: args[3].(string), accountID: args[4].(string),
		direction: uint8(args[5].(int)), amountMinor: args[6].(int64),
	})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execInsertHold(args []any) (pgconn.CommandTag, error) {
	tID, hID, idem := args[0].(string), args[1].(string), args[2].(string)
	hk := key2(tID, hID)
	ik := key2(tID, idem)
	if _, ok := t.working.holds[hk]; ok {
		return pgconn.CommandTag{}, pgUniqueViolation("holds_pkey")
	}
	if _, ok := t.working.holdIdems[ik]; ok {
		return pgconn.CommandTag{}, pgUniqueViolation("holds_tenant_id_idempotency_key_key")
	}
	t.working.holds[hk] = holdRec{
		tenantID: tID, holdID: hID, idemKey: idem,
		debitAccountID: args[3].(string), creditAccountID: args[4].(string),
		currency: args[5].(string), amountMinor: args[6].(int64),
		capturedMinor: 0, status: args[7].(string),
		expiresNs: args[8].(int64), createdNs: args[9].(int64),
		updatedNs: args[10].(int64), metadataJSON: args[11].(string),
	}
	t.working.holdIdems[ik] = hID
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execTamperOnly(norm string, args []any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(norm, "update ledger_postings set amount_minor = $1 where tenant_id = $2 and entry_seq = $3 and leg_index = $4") {
		tID := args[1].(string)
		seq, idx := args[2].(int64), args[3].(int)
		list := t.working.postings[tID]
		for i := range list {
			if list[i].entrySeq == seq && list[i].legIndex == idx {
				list[i].amountMinor = args[0].(int64)
			}
		}
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "delete from journal_entries where tenant_id = $1 and seq = $2") {
		tID := args[0].(string)
		seq := args[1].(int64)
		t.working.entries[tID] = slices.DeleteFunc(t.working.entries[tID], func(e journalRec) bool { return e.seq == seq })
		t.working.postings[tID] = slices.DeleteFunc(t.working.postings[tID], func(p postingRec) bool { return p.entrySeq == seq })
		return pgconn.NewCommandTag("DELETE 1"), nil
	}
	return pgconn.CommandTag{}, fmt.Errorf("unsupported tamper SQL: %s", norm)
}
