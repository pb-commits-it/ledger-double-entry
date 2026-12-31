package testpgsim

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type simTx struct {
	pool        *Pool
	working     *dbState
	addedIdems  map[string]idemRec
	openRows    *simRows
	txSeq       uint64
	closed      bool
	readOnly    bool
	bypass40001 bool
	lockStage   int // 1=accounts, 2=holds, 3=tenant_heads
}

func (t *simTx) checkConnNotBusy() error {
	if t.openRows != nil && !t.openRows.closed {
		return fmt.Errorf("conn busy")
	}
	return nil
}

func key2(a, b string) string { return a + "\x00" + b }

func (t *simTx) Begin(ctx context.Context) (pgx.Tx, error) { return t, ctx.Err() }
func (t *simTx) Conn() *pgx.Conn                           { return nil }
func (t *simTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, fmt.Errorf("not supported")
}
func (t *simTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (t *simTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (t *simTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, nil
}

func (t *simTx) Commit(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	if t.readOnly {
		return nil
	}
	defer t.pool.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !t.bypass40001 && t.pool.opts.Inject40001EveryN > 0 && t.txSeq%t.pool.opts.Inject40001EveryN == 0 {
		t.pool.retriesObserved.Add(1)
		return pgSerializationFailure()
	}
	for k, v := range t.addedIdems {
		t.working.idems[k] = v
	}
	t.pool.state = t.working
	return nil
}

func (t *simTx) Rollback(_ context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	if !t.readOnly {
		t.pool.mu.Unlock()
	}
	return nil
}

func normalizeSQL(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

func (t *simTx) Exec(ctx context.Context, sqlStr string, args ...any) (pgconn.CommandTag, error) {
	if err := ctx.Err(); err != nil {
		return pgconn.CommandTag{}, err
	}
	if err := t.checkConnNotBusy(); err != nil {
		return pgconn.CommandTag{}, err
	}
	norm := normalizeSQL(sqlStr)
	switch {
	case strings.Contains(norm, "create table if not exists tenant_heads"):
		if !strings.Contains(norm, "errcode = '23000'") || !strings.Contains(norm, "before update or delete") {
			return pgconn.CommandTag{}, fmt.Errorf("postgres schema missing 23000 immutability triggers")
		}
		t.working.migrated = true
		return pgconn.NewCommandTag("CREATE"), nil

	case strings.HasPrefix(norm, "insert into tenant_heads"):
		tID := args[0].(string)
		if _, ok := t.working.heads[tID]; !ok {
			var h [32]byte
			copy(h[:], args[1].([]byte))
			t.working.heads[tID] = tenantHeadRec{lastSeq: 0, lastHash: h}
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "insert into tenant_outbox_heads"):
		if strings.Contains(norm, "select tenant_id, 0, $1 from tenant_heads") {
			var h [32]byte
			copy(h[:], args[0].([]byte))
			for tID := range t.working.heads {
				if _, ok := t.working.outboxHeads[tID]; !ok {
					t.working.outboxHeads[tID] = outboxHeadRec{lastEventSeq: 0, lastEventHash: h}
				}
			}
		} else {
			tID := args[0].(string)
			if _, ok := t.working.outboxHeads[tID]; !ok {
				var h [32]byte
				copy(h[:], args[1].([]byte))
				t.working.outboxHeads[tID] = outboxHeadRec{lastEventSeq: 0, lastEventHash: h}
			}
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "insert into outbox_events"):
		return t.execInsertOutboxEvent(args)

	case strings.HasPrefix(norm, "update tenant_outbox_heads set last_event_seq"):
		tID := args[2].(string)
		var h [32]byte
		copy(h[:], args[1].([]byte))
		t.working.outboxHeads[tID] = outboxHeadRec{lastEventSeq: args[0].(int64), lastEventHash: h}
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "insert into outbox_consumers"):
		tID, cID, ackSeq, updNs := args[0].(string), args[1].(string), args[2].(int64), args[3].(int64)
		k := key2(tID, cID)
		prev := t.working.outboxConsumers[k]
		if ackSeq > prev.lastAckedSeq {
			prev.lastAckedSeq = ackSeq
		}
		prev.updatedNs = updNs
		t.working.outboxConsumers[k] = prev
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "insert into tenant_schema_watermarks"):
		if strings.Contains(norm, "where tenant_id = $1") {
			tID := args[0].(string)
			if _, ok := t.working.schemaWatermarks[tID]; !ok {
				head := t.working.heads[tID]
				t.working.schemaWatermarks[tID] = head.lastSeq + 1
			}
		} else {
			for tID, head := range t.working.heads {
				if _, ok := t.working.schemaWatermarks[tID]; !ok {
					t.working.schemaWatermarks[tID] = head.lastSeq + 1
				}
			}
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "insert into accounts"):
		tID, aID := args[0].(string), args[1].(string)
		k := key2(tID, aID)
		if _, exists := t.working.accounts[k]; exists {
			return pgconn.CommandTag{}, pgUniqueViolation("accounts_pkey")
		}
		t.working.accounts[k] = accountRec{
			accountID:     aID,
			name:          args[2].(string),
			currency:      args[3].(string),
			normalSide:    uint8(args[4].(int)),
			enforceNonNeg: args[5].(bool),
			createdNs:     args[6].(int64),
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "update accounts set posted_debits = $1, posted_credits = $2, pending_debits = $3, pending_credits = $4"):
		k := key2(args[4].(string), args[5].(string))
		rec := t.working.accounts[k]
		rec.postedDebits = args[0].(int64)
		rec.postedCredits = args[1].(int64)
		rec.pendingDebits = args[2].(int64)
		rec.pendingCredits = args[3].(int64)
		t.working.accounts[k] = rec
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update accounts set posted_debits = $1, posted_credits = $2"):
		k := key2(args[2].(string), args[3].(string))
		rec := t.working.accounts[k]
		rec.postedDebits = args[0].(int64)
		rec.postedCredits = args[1].(int64)
		t.working.accounts[k] = rec
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update accounts set pending_debits = $1, pending_credits = $2"):
		k := key2(args[2].(string), args[3].(string))
		rec := t.working.accounts[k]
		rec.pendingDebits = args[0].(int64)
		rec.pendingCredits = args[1].(int64)
		t.working.accounts[k] = rec
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "insert into journal_entries"):
		return t.execInsertJournal(args)

	case strings.HasPrefix(norm, "insert into ledger_postings"):
		return t.execInsertPosting(args)

	case strings.HasPrefix(norm, "insert into fx_conversions"):
		return t.execInsertFXConversion(args)

	case strings.HasPrefix(norm, "insert into journal_entry_effective_dates"):
		return t.execInsertEffectiveDate(args)

	case strings.HasPrefix(norm, "insert into scheduled_entries"):
		return t.execInsertScheduled(args)

	case strings.HasPrefix(norm, "update scheduled_entries set status = $1, posted_entry_id = $2, posted_entry_seq = $3, updated_ns = $4"):
		k := key2(args[4].(string), args[5].(string))
		sr := t.working.scheduled[k]
		newStatus := args[0].(string)
		if t.working.triggersEnabled && (sr.status != "pending" || (newStatus != "posted" && newStatus != "failed" && newStatus != "canceled")) {
			return pgconn.CommandTag{}, pgImmutableViolation("scheduled_entries allows only pending -> posted|failed|canceled with immutable payload")
		}
		sr.status = newStatus
		sr.postedEntryID = args[1].(string)
		sr.postedEntrySeq = args[2].(int64)
		sr.updatedNs = args[3].(int64)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update scheduled_entries set status = $1, failure_reason = $2, updated_ns = $3"):
		k := key2(args[3].(string), args[4].(string))
		sr := t.working.scheduled[k]
		newStatus := args[0].(string)
		if t.working.triggersEnabled && (sr.status != "pending" || (newStatus != "posted" && newStatus != "failed" && newStatus != "canceled")) {
			return pgconn.CommandTag{}, pgImmutableViolation("scheduled_entries allows only pending -> posted|failed|canceled with immutable payload")
		}
		sr.status = newStatus
		sr.failureReason = args[1].(string)
		sr.updatedNs = args[2].(int64)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update scheduled_entries set status = $1, updated_ns = $2"):
		k := key2(args[2].(string), args[3].(string))
		sr := t.working.scheduled[k]
		newStatus := args[0].(string)
		if t.working.triggersEnabled && (sr.status != "pending" || (newStatus != "posted" && newStatus != "failed" && newStatus != "canceled")) {
			return pgconn.CommandTag{}, pgImmutableViolation("scheduled_entries allows only pending -> posted|failed|canceled with immutable payload")
		}
		sr.status = newStatus
		sr.updatedNs = args[1].(int64)
		t.working.scheduled[k] = sr
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update scheduled_entries"):
		if t.working.triggersEnabled {
			return pgconn.CommandTag{}, pgImmutableViolation("scheduled_entries allows only pending -> posted|failed|canceled with immutable payload")
		}
		return t.execTamperOnly(norm, args)

	case strings.HasPrefix(norm, "update tenant_heads set last_seq"):
		tID := args[2].(string)
		var h [32]byte
		copy(h[:], args[1].([]byte))
		t.working.heads[tID] = tenantHeadRec{lastSeq: args[0].(int64), lastHash: h}
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "insert into holds"):
		return t.execInsertHold(args)

	case strings.HasPrefix(norm, "update holds set status = $1, captured_minor = $2"):
		k := key2(args[4].(string), args[5].(string))
		hr := t.working.holds[k]
		hr.status = args[0].(string)
		hr.capturedMinor = args[1].(int64)
		hr.captureEntryID = args[2].(string)
		hr.updatedNs = args[3].(int64)
		t.working.holds[k] = hr
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "update holds set status = $1, capture_entry_id = $2"):
		k := key2(args[3].(string), args[4].(string))
		hr := t.working.holds[k]
		hr.status = args[0].(string)
		hr.captureEntryID = args[1].(string)
		hr.updatedNs = args[2].(int64)
		t.working.holds[k] = hr
		return pgconn.NewCommandTag("UPDATE 1"), nil

	case strings.HasPrefix(norm, "insert into idempotency_keys"):
		k := key2(args[0].(string), args[1].(string))
		if _, exists := t.working.idems[k]; exists {
			return pgconn.CommandTag{}, pgUniqueViolation("idempotency_keys_pkey")
		}
		if _, exists := t.addedIdems[k]; exists {
			return pgconn.CommandTag{}, pgUniqueViolation("idempotency_keys_pkey")
		}
		if t.addedIdems == nil {
			t.addedIdems = make(map[string]idemRec, 1)
		}
		rh := make([]byte, len(args[3].([]byte)))
		copy(rh, args[3].([]byte))
		t.addedIdems[k] = idemRec{
			opType: args[2].(string), requestHash: rh,
			responseJSON: args[4].(string), createdNs: args[5].(int64),
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil

	case strings.HasPrefix(norm, "update ledger_postings"), strings.HasPrefix(norm, "delete from ledger_postings"),
		strings.HasPrefix(norm, "update journal_entries"), strings.HasPrefix(norm, "delete from journal_entries"),
		strings.HasPrefix(norm, "update fx_conversions"), strings.HasPrefix(norm, "delete from fx_conversions"),
		strings.HasPrefix(norm, "update journal_entry_effective_dates"), strings.HasPrefix(norm, "delete from journal_entry_effective_dates"),
		strings.HasPrefix(norm, "update tenant_schema_watermarks"), strings.HasPrefix(norm, "delete from tenant_schema_watermarks"),
		strings.HasPrefix(norm, "update outbox_events"), strings.HasPrefix(norm, "delete from outbox_events"),
		strings.HasPrefix(norm, "delete from tenant_outbox_heads"),
		strings.HasPrefix(norm, "truncate"):
		if t.working.triggersEnabled && !strings.HasPrefix(norm, "delete from tenant_outbox_heads") {
			return pgconn.CommandTag{}, pgImmutableViolation("ledger table is append-only")
		}
		return t.execTamperOnly(norm, args)
	}
	return pgconn.CommandTag{}, fmt.Errorf("unsupported exec SQL: %s", norm)
}

func enforceSortedIDs(ids []string) error {
	if !slices.IsSorted(ids) || len(slices.Compact(append([]string(nil), ids...))) != len(ids) {
		return pgDeadlockDetected(fmt.Sprintf("non-canonical account lock order: %v", ids))
	}
	return nil
}
