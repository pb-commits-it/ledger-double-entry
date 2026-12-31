package testpgsim

import (
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

func (t *simTx) execInsertJournal(args []any) (pgconn.CommandTag, error) {
	tID := args[0].(string)
	entryID := args[2].(string)
	idem := args[4].(string)
	for _, existing := range t.working.entries[tID] {
		if existing.entryID == entryID {
			return pgconn.CommandTag{}, pgUniqueViolation("journal_entries_tenant_id_entry_id_key")
		}
		if existing.idemKey == idem {
			return pgconn.CommandTag{}, pgUniqueViolation("journal_entries_tenant_id_idempotency_key_key")
		}
	}
	prev := append([]byte(nil), args[9].([]byte)...)
	curr := append([]byte(nil), args[10].([]byte)...)
	t.working.entries[tID] = append(t.working.entries[tID], journalRec{
		tenantID: tID, seq: args[1].(int64), entryID: entryID,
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

func (t *simTx) execInsertFXConversion(args []any) (pgconn.CommandTag, error) {
	tID, convID, idem := args[0].(string), args[1].(string), args[2].(string)
	for _, existing := range t.working.fxConversions[tID] {
		if existing.conversionID == convID {
			return pgconn.CommandTag{}, pgUniqueViolation("fx_conversions_pkey")
		}
		if existing.idemKey == idem {
			return pgconn.CommandTag{}, pgUniqueViolation("fx_conversions_tenant_id_idempotency_key_key")
		}
	}
	t.working.fxConversions[tID] = append(t.working.fxConversions[tID], fxConvRec{
		tenantID:                tID,
		conversionID:            convID,
		idemKey:                 idem,
		sourceEntrySeq:          args[3].(int64),
		destEntrySeq:            args[4].(int64),
		sourceAccountID:         args[5].(string),
		sourceClearingAccountID: args[6].(string),
		feeAccountID:            args[7].(string),
		destClearingAccountID:   args[8].(string),
		destAccountID:           args[9].(string),
		roundingAccountID:       args[10].(string),
		sourceCurrency:          args[11].(string),
		destCurrency:            args[12].(string),
		sourceAmountMinor:       args[13].(int64),
		feeMinor:                args[14].(int64),
		netSourceMinor:          args[15].(int64),
		baseDestMinor:           args[16].(int64),
		roundingDeltaMinor:      args[17].(int64),
		destAmountMinor:         args[18].(int64),
		rateNum:                 args[19].(int64),
		rateDen:                 args[20].(int64),
		remainderNum:            args[21].(int64),
		roundingMode:            args[22].(string),
		committedNs:             args[23].(int64),
	})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execInsertEffectiveDate(args []any) (pgconn.CommandTag, error) {
	tID, seq, effNs := args[0].(string), args[1].(int64), args[2].(int64)
	for _, existing := range t.working.effectiveDates[tID] {
		if existing.entrySeq == seq {
			return pgconn.CommandTag{}, pgUniqueViolation("journal_entry_effective_dates_pkey")
		}
	}
	t.working.effectiveDates[tID] = append(t.working.effectiveDates[tID], effectiveDateRec{
		tenantID: tID, entrySeq: seq, effectiveNs: effNs,
	})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execInsertScheduled(args []any) (pgconn.CommandTag, error) {
	tID, sID, idem := args[0].(string), args[1].(string), args[2].(string)
	sk := key2(tID, sID)
	ik := key2(tID, idem)
	if _, ok := t.working.scheduled[sk]; ok {
		return pgconn.CommandTag{}, pgUniqueViolation("scheduled_entries_pkey")
	}
	if _, ok := t.working.scheduledIdems[ik]; ok {
		return pgconn.CommandTag{}, pgUniqueViolation("scheduled_entries_tenant_id_idempotency_key_key")
	}
	t.working.scheduled[sk] = scheduledRec{
		tenantID: tID, scheduleID: sID, idemKey: idem,
		currency: args[3].(string), legsJSON: args[4].(string),
		metadataJSON: args[5].(string), effectiveNs: args[6].(int64),
		status: args[7].(string), createdNs: args[8].(int64), updatedNs: args[9].(int64),
	}
	t.working.scheduledIdems[ik] = sID
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execInsertOutboxEvent(args []any) (pgconn.CommandTag, error) {
	tID := args[0].(string)
	evSeq, evID := args[1].(int64), args[2].(string)
	for _, existing := range t.working.outboxEvents[tID] {
		if existing.eventSeq == evSeq {
			return pgconn.CommandTag{}, pgUniqueViolation("outbox_events_pkey")
		}
		if existing.eventID == evID {
			return pgconn.CommandTag{}, pgUniqueViolation("outbox_events_tenant_id_event_id_key")
		}
	}
	prevH := append([]byte(nil), args[7].([]byte)...)
	evH := append([]byte(nil), args[8].([]byte)...)
	t.working.outboxEvents[tID] = append(t.working.outboxEvents[tID], outboxEventRec{
		tenantID:      tID,
		eventSeq:      evSeq,
		eventID:       evID,
		eventType:     args[3].(string),
		resourceID:    args[4].(string),
		journalSeq:    args[5].(int64),
		payloadJSON:   args[6].(string),
		prevEventHash: prevH,
		eventHash:     evH,
		committedNs:   args[9].(int64),
	})
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (t *simTx) execTamperOnly(norm string, args []any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(norm, "delete from tenant_outbox_heads where tenant_id = $1") {
		delete(t.working.outboxHeads, args[0].(string))
		return pgconn.NewCommandTag("DELETE 1"), nil
	}
	if strings.HasPrefix(norm, "update outbox_events set payload_json = $1, event_hash = $2 where tenant_id = $3 and event_seq = $4") {
		tID, seq := args[2].(string), args[3].(int64)
		list := t.working.outboxEvents[tID]
		for i := range list {
			if list[i].eventSeq == seq {
				list[i].payloadJSON = args[0].(string)
				list[i].eventHash = append([]byte(nil), args[1].([]byte)...)
			}
		}
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "update journal_entry_effective_dates set effective_ns = $1 where tenant_id = $2 and entry_seq = $3") {
		tID, seq := args[1].(string), args[2].(int64)
		list := t.working.effectiveDates[tID]
		for i := range list {
			if list[i].entrySeq == seq {
				list[i].effectiveNs = args[0].(int64)
			}
		}
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "delete from journal_entry_effective_dates where tenant_id = $1 and entry_seq = $2") {
		tID, seq := args[0].(string), args[1].(int64)
		t.working.effectiveDates[tID] = slices.DeleteFunc(t.working.effectiveDates[tID], func(r effectiveDateRec) bool {
			return r.entrySeq == seq
		})
		return pgconn.NewCommandTag("DELETE 1"), nil
	}
	if strings.HasPrefix(norm, "update tenant_schema_watermarks set effective_date_enforced_from_seq = $1 where tenant_id = $2") {
		t.working.schemaWatermarks[args[1].(string)] = args[0].(int64)
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "update fx_conversions set fee_minor = $1, net_source_minor = $2, rate_den = $3 where tenant_id = $4 and conversion_id = $5") {
		tID, convID := args[3].(string), args[4].(string)
		list := t.working.fxConversions[tID]
		for i := range list {
			if list[i].conversionID == convID {
				list[i].feeMinor = args[0].(int64)
				list[i].netSourceMinor = args[1].(int64)
				list[i].rateDen = args[2].(int64)
			}
		}
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "delete from fx_conversions where tenant_id = $1 and conversion_id = $2") {
		tID, convID := args[0].(string), args[1].(string)
		t.working.fxConversions[tID] = slices.DeleteFunc(t.working.fxConversions[tID], func(r fxConvRec) bool {
			return r.conversionID == convID
		})
		return pgconn.NewCommandTag("DELETE 1"), nil
	}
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
	if strings.HasPrefix(norm, "update scheduled_entries set status = $1, posted_entry_id = $2, posted_entry_seq = $3 where tenant_id = $4 and schedule_id = $5") {
		k := key2(args[3].(string), args[4].(string))
		sr := t.working.scheduled[k]
		sr.status = args[0].(string)
		sr.postedEntryID = args[1].(string)
		sr.postedEntrySeq = args[2].(int64)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "update scheduled_entries set status = $1 where tenant_id = $2 and schedule_id = $3") {
		k := key2(args[1].(string), args[2].(string))
		sr := t.working.scheduled[k]
		sr.status = args[0].(string)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	if strings.HasPrefix(norm, "update scheduled_entries set legs_json = $1 where tenant_id = $2 and schedule_id = $3") {
		k := key2(args[1].(string), args[2].(string))
		sr := t.working.scheduled[k]
		sr.legsJSON = args[0].(string)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil
	}
	return pgconn.CommandTag{}, fmt.Errorf("unsupported tamper SQL: %s", norm)
}
