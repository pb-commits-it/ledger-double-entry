package testpgsim

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Options struct {
	EnforceByteLockOrder bool
	Inject40001EveryN    uint64
}

type tenantHeadRec struct {
	lastSeq  int64
	lastHash [32]byte
}

type accountRec struct {
	accountID      string
	name           string
	currency       string
	normalSide     uint8
	enforceNonNeg  bool
	postedDebits   int64
	postedCredits  int64
	pendingDebits  int64
	pendingCredits int64
	createdNs      int64
}

type journalRec struct {
	tenantID     string
	seq          int64
	entryID      string
	entryType    string
	idemKey      string
	holdID       string
	currency     string
	metadataJSON string
	committedNs  int64
	prevHash     []byte
	entryHash    []byte
}

type postingRec struct {
	tenantID    string
	entrySeq    int64
	legIndex    int
	entryID     string
	accountID   string
	direction   uint8
	amountMinor int64
}

type holdRec struct {
	tenantID        string
	holdID          string
	idemKey         string
	debitAccountID  string
	creditAccountID string
	currency        string
	amountMinor     int64
	capturedMinor   int64
	status          string
	captureEntryID  string
	expiresNs       int64
	createdNs       int64
	updatedNs       int64
	metadataJSON    string
}

type idemRec struct {
	opType       string
	requestHash  []byte
	responseJSON string
	createdNs    int64
}

type fxConvRec struct {
	tenantID                string
	conversionID            string
	idemKey                 string
	sourceEntrySeq          int64
	destEntrySeq            int64
	sourceAccountID         string
	sourceClearingAccountID string
	feeAccountID            string
	destClearingAccountID   string
	destAccountID           string
	roundingAccountID       string
	sourceCurrency          string
	destCurrency            string
	sourceAmountMinor       int64
	feeMinor                int64
	netSourceMinor          int64
	baseDestMinor           int64
	roundingDeltaMinor      int64
	destAmountMinor         int64
	rateNum                 int64
	rateDen                 int64
	remainderNum            int64
	roundingMode            string
	committedNs             int64
}

type effectiveDateRec struct {
	tenantID    string
	entrySeq    int64
	effectiveNs int64
}

type scheduledRec struct {
	tenantID       string
	scheduleID     string
	idemKey        string
	currency       string
	legsJSON       string
	metadataJSON   string
	effectiveNs    int64
	status         string
	postedEntryID  string
	postedEntrySeq int64
	failureReason  string
	createdNs      int64
	updatedNs      int64
}

type outboxHeadRec struct {
	lastEventSeq  int64
	lastEventHash [32]byte
}

type outboxEventRec struct {
	tenantID      string
	eventSeq      int64
	eventID       string
	eventType     string
	resourceID    string
	journalSeq    int64
	payloadJSON   string
	prevEventHash []byte
	eventHash     []byte
	committedNs   int64
}

type outboxConsumerRec struct {
	lastAckedSeq int64
	updatedNs    int64
}

type dbState struct {
	migrated         bool
	triggersEnabled  bool
	heads            map[string]tenantHeadRec
	schemaWatermarks map[string]int64
	outboxHeads      map[string]outboxHeadRec
	accounts         map[string]accountRec // key: tenant + "\x00" + accountID
	entries          map[string][]journalRec
	postings         map[string][]postingRec
	fxConversions    map[string][]fxConvRec
	effectiveDates   map[string][]effectiveDateRec
	outboxEvents     map[string][]outboxEventRec
	outboxConsumers  map[string]outboxConsumerRec // key: tenant + "\x00" + consumerID
	holds            map[string]holdRec           // key: tenant + "\x00" + holdID
	holdIdems        map[string]string            // key: tenant + "\x00" + idemKey -> holdID
	scheduled        map[string]scheduledRec      // key: tenant + "\x00" + scheduleID
	scheduledIdems   map[string]string            // key: tenant + "\x00" + idemKey -> scheduleID
	idems            map[string]idemRec           // key: tenant + "\x00" + idemKey
}

func cloneState(src *dbState) *dbState {
	dst := &dbState{
		migrated:         src.migrated,
		triggersEnabled:  src.triggersEnabled,
		heads:            make(map[string]tenantHeadRec, len(src.heads)),
		schemaWatermarks: make(map[string]int64, len(src.schemaWatermarks)),
		outboxHeads:      make(map[string]outboxHeadRec, len(src.outboxHeads)),
		accounts:         make(map[string]accountRec, len(src.accounts)),
		entries:          make(map[string][]journalRec, len(src.entries)),
		postings:         make(map[string][]postingRec, len(src.postings)),
		fxConversions:    make(map[string][]fxConvRec, len(src.fxConversions)),
		effectiveDates:   make(map[string][]effectiveDateRec, len(src.effectiveDates)),
		outboxEvents:     make(map[string][]outboxEventRec, len(src.outboxEvents)),
		outboxConsumers:  make(map[string]outboxConsumerRec, len(src.outboxConsumers)),
		holds:            make(map[string]holdRec, len(src.holds)),
		holdIdems:        make(map[string]string, len(src.holdIdems)),
		scheduled:        make(map[string]scheduledRec, len(src.scheduled)),
		scheduledIdems:   make(map[string]string, len(src.scheduledIdems)),
		idems:            src.idems,
	}
	for k, v := range src.heads {
		dst.heads[k] = v
	}
	for k, v := range src.schemaWatermarks {
		dst.schemaWatermarks[k] = v
	}
	for k, v := range src.outboxHeads {
		dst.outboxHeads[k] = v
	}
	for k, v := range src.accounts {
		dst.accounts[k] = v
	}
	for k, list := range src.entries {
		if src.triggersEnabled {
			dst.entries[k] = list[:len(list):len(list)]
		} else {
			cp := make([]journalRec, len(list))
			copy(cp, list)
			dst.entries[k] = cp
		}
	}
	for k, list := range src.postings {
		if src.triggersEnabled {
			dst.postings[k] = list[:len(list):len(list)]
		} else {
			cp := make([]postingRec, len(list))
			copy(cp, list)
			dst.postings[k] = cp
		}
	}
	for k, list := range src.fxConversions {
		if src.triggersEnabled {
			dst.fxConversions[k] = list[:len(list):len(list)]
		} else {
			cp := make([]fxConvRec, len(list))
			copy(cp, list)
			dst.fxConversions[k] = cp
		}
	}
	for k, list := range src.effectiveDates {
		if src.triggersEnabled {
			dst.effectiveDates[k] = list[:len(list):len(list)]
		} else {
			cp := make([]effectiveDateRec, len(list))
			copy(cp, list)
			dst.effectiveDates[k] = cp
		}
	}
	for k, list := range src.outboxEvents {
		if src.triggersEnabled {
			dst.outboxEvents[k] = list[:len(list):len(list)]
		} else {
			cp := make([]outboxEventRec, len(list))
			copy(cp, list)
			dst.outboxEvents[k] = cp
		}
	}
	for k, v := range src.outboxConsumers {
		dst.outboxConsumers[k] = v
	}
	for k, v := range src.holds {
		dst.holds[k] = v
	}
	for k, v := range src.holdIdems {
		dst.holdIdems[k] = v
	}
	for k, v := range src.scheduled {
		dst.scheduled[k] = v
	}
	for k, v := range src.scheduledIdems {
		dst.scheduledIdems[k] = v
	}
	return dst
}

type Pool struct {
	opts            Options
	mu              sync.Mutex
	state           *dbState
	txCounter       atomic.Uint64
	retriesObserved atomic.Uint64
}

func NewPool(opts Options) *Pool {
	return &Pool{
		opts: opts,
		state: &dbState{
			triggersEnabled:  true,
			heads:            make(map[string]tenantHeadRec),
			schemaWatermarks: make(map[string]int64),
			outboxHeads:      make(map[string]outboxHeadRec),
			accounts:         make(map[string]accountRec),
			entries:          make(map[string][]journalRec),
			postings:         make(map[string][]postingRec),
			fxConversions:    make(map[string][]fxConvRec),
			effectiveDates:   make(map[string][]effectiveDateRec),
			outboxEvents:     make(map[string][]outboxEventRec),
			outboxConsumers:  make(map[string]outboxConsumerRec),
			holds:            make(map[string]holdRec),
			holdIdems:        make(map[string]string),
			scheduled:        make(map[string]scheduledRec),
			scheduledIdems:   make(map[string]string),
			idems:            make(map[string]idemRec),
		},
	}
}

func (p *Pool) Close() {}

func (p *Pool) RetriesObserved() uint64 { return p.retriesObserved.Load() }

func (p *Pool) SetTriggersEnabled(enabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state.triggersEnabled = enabled
}

func (p *Pool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	tx := &simTx{
		pool:        p,
		working:     cloneState(p.state),
		txSeq:       p.txCounter.Add(1),
		bypass40001: opts.AccessMode == pgx.ReadOnly,
	}
	return tx, nil
}

func (p *Pool) Exec(ctx context.Context, sqlStr string, args ...any) (pgconn.CommandTag, error) {
	tx, err := p.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	stx := tx.(*simTx)
	stx.bypass40001 = true
	tag, err := tx.Exec(ctx, sqlStr, args...)
	if err != nil {
		_ = tx.Rollback(ctx)
		return pgconn.CommandTag{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return pgconn.CommandTag{}, err
	}
	return tag, nil
}

func (p *Pool) Query(ctx context.Context, sqlStr string, args ...any) (pgx.Rows, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ro := &simTx{pool: p, working: p.state, readOnly: true}
	return ro.Query(ctx, sqlStr, args...)
}

func (p *Pool) QueryRow(ctx context.Context, sqlStr string, args ...any) pgx.Row {
	p.mu.Lock()
	defer p.mu.Unlock()
	ro := &simTx{pool: p, working: p.state, readOnly: true}
	return ro.QueryRow(ctx, sqlStr, args...)
}
