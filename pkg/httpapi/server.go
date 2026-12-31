package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func NewHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
}

func writeEntryOutcome(w http.ResponseWriter, entry ledger.JournalEntry) {
	status := http.StatusCreated
	if entry.Replayed {
		status = http.StatusOK
		w.Header().Set("X-Idempotent-Replay", "true")
	} else {
		w.Header().Set("X-Idempotent-Replay", "false")
	}
	writeJSON(w, status, entry)
}

type routeBinding struct {
	spec    RouteSpec
	opIdx   int // -1 for non-domain endpoints (/healthz, /metrics, /v1/metrics)
	handler func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc
}

var routeBindings = []routeBinding{
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/healthz", RequiresIdempotencyKey: false},
		opIdx: -1,
		handler: func(_ ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/metrics", RequiresIdempotencyKey: false},
		opIdx: -1,
		handler: func(_ ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
				w.Header().Set("X-Content-Type-Options", "nosniff")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(metrics.RenderPrometheus()))
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/metrics", RequiresIdempotencyKey: false},
		opIdx: -1,
		handler: func(_ ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, http.StatusOK, metrics.Snapshot())
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/accounts", RequiresIdempotencyKey: false},
		opIdx: opCreateAccount,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req ledger.CreateAccountReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				acct, err := eng.CreateAccount(r.Context(), req)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusCreated, acct)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/accounts/{id}/balances", RequiresIdempotencyKey: false},
		opIdx: opGetBalance,
		handler: func(eng ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				bal, err := eng.GetBalance(r.Context(), resolveTenantQuery(r), r.PathValue("id"))
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, bal)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/transfers", RequiresIdempotencyKey: true},
		opIdx: opPostTransfer,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req transferReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				entry, err := eng.PostTransfer(r.Context(), ledger.PostCommand{
					TenantID: req.TenantID, IdempotencyKey: idemKey, Currency: req.Currency,
					Legs: req.Legs, MetadataJSON: req.Metadata, EffectiveAt: req.EffectiveAt,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeEntryOutcome(w, entry)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/holds", RequiresIdempotencyKey: true},
		opIdx: opPlaceHold,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req holdReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				hold, err := eng.PlaceHold(r.Context(), ledger.HoldCommand{
					TenantID: req.TenantID, HoldID: req.HoldID, IdempotencyKey: idemKey,
					DebitAccountID: req.DebitAccountID, CreditAccountID: req.CreditAccountID,
					Currency: req.Currency, AmountMinor: req.AmountMinor,
					ExpiresAt: req.ExpiresAt, MetadataJSON: req.Metadata,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				status := http.StatusCreated
				if hold.Replayed {
					status = http.StatusOK
					w.Header().Set("X-Idempotent-Replay", "true")
				} else {
					w.Header().Set("X-Idempotent-Replay", "false")
				}
				writeJSON(w, status, hold)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/holds/{id}/capture", RequiresIdempotencyKey: true},
		opIdx: opCaptureHold,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req captureReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				entry, err := eng.CaptureHold(r.Context(), ledger.CaptureCommand{
					TenantID: req.TenantID, HoldID: r.PathValue("id"),
					IdempotencyKey: idemKey, AmountMinor: req.AmountMinor, MetadataJSON: req.Metadata,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeEntryOutcome(w, entry)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/holds/{id}/void", RequiresIdempotencyKey: true},
		opIdx: opVoidHold,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req voidReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				entry, err := eng.VoidHold(r.Context(), req.TenantID, r.PathValue("id"), idemKey)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeEntryOutcome(w, entry)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/holds/sweep", RequiresIdempotencyKey: false},
		opIdx: opSweepHolds,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				var req sweepReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				tID, err := ledger.ValidateIdentifier(req.TenantID, "tenant_id")
				if err != nil {
					writeDomainError(w, err)
					return
				}
				now := time.Now().UTC()
				var swept int
				if ts, ok := eng.(TenantSweeper); ok {
					swept, err = ts.SweepTenantExpiredHolds(r.Context(), tID, now, req.Limit)
				} else {
					swept, err = eng.SweepExpiredHolds(r.Context(), now, req.Limit)
				}
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, map[string]int{"swept": swept})
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/fx/convert", RequiresIdempotencyKey: true},
		opIdx: opConvertFX,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				fxEng, ok := eng.(ledger.FXEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req fxConvertReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				conv, err := fxEng.ConvertFX(r.Context(), ledger.FXConvertCommand{
					TenantID:                req.TenantID,
					IdempotencyKey:          idemKey,
					SourceAccountID:         req.SourceAccountID,
					SourceClearingAccountID: req.SourceClearingAccountID,
					FeeAccountID:            req.FeeAccountID,
					DestClearingAccountID:   req.DestClearingAccountID,
					DestAccountID:           req.DestAccountID,
					RoundingAccountID:       req.RoundingAccountID,
					SourceCurrency:          req.SourceCurrency,
					DestCurrency:            req.DestCurrency,
					SourceAmountMinor:       req.SourceAmountMinor,
					FeeMinor:                req.FeeMinor,
					RateNum:                 req.RateNum,
					RateDen:                 req.RateDen,
					RoundingMode:            req.RoundingMode,
					MetadataJSON:            req.Metadata,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				status := http.StatusCreated
				if conv.Replayed {
					status = http.StatusOK
					w.Header().Set("X-Idempotent-Replay", "true")
				} else {
					w.Header().Set("X-Idempotent-Replay", "false")
				}
				writeJSON(w, status, conv)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/batches", RequiresIdempotencyKey: true},
		opIdx: opPostBatch,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				batchEng, ok := eng.(ledger.BatchEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req batchReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				specs := make([]ledger.BatchEntrySpec, len(req.Entries))
				for i, e := range req.Entries {
					specs[i] = ledger.BatchEntrySpec{
						Currency:     e.Currency,
						Legs:         e.Legs,
						MetadataJSON: e.Metadata,
						EffectiveAt:  e.EffectiveAt,
					}
				}
				res, err := batchEng.PostBatch(r.Context(), ledger.BatchCommand{
					TenantID:       req.TenantID,
					IdempotencyKey: idemKey,
					Entries:        specs,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				status := http.StatusCreated
				if res.Replayed {
					status = http.StatusOK
					w.Header().Set("X-Idempotent-Replay", "true")
				} else {
					w.Header().Set("X-Idempotent-Replay", "false")
				}
				writeJSON(w, status, res)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/scheduled", RequiresIdempotencyKey: true},
		opIdx: opScheduleEntry,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				schedEng, ok := eng.(ledger.ScheduleEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req scheduleReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				res, err := schedEng.ScheduleEntry(r.Context(), ledger.ScheduledEntryCommand{
					TenantID:       req.TenantID,
					ScheduleID:     req.ScheduleID,
					IdempotencyKey: idemKey,
					Currency:       req.Currency,
					Legs:           req.Legs,
					EffectiveAt:    req.EffectiveAt,
					MetadataJSON:   req.Metadata,
				})
				if err != nil {
					writeDomainError(w, err)
					return
				}
				status := http.StatusCreated
				if res.Replayed {
					status = http.StatusOK
					w.Header().Set("X-Idempotent-Replay", "true")
				} else {
					w.Header().Set("X-Idempotent-Replay", "false")
				}
				writeJSON(w, status, res)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/scheduled/materialize", RequiresIdempotencyKey: false},
		opIdx: opMaterializeScheduled,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				schedEng, ok := eng.(ledger.ScheduleEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req materializeReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				tID, err := ledger.ValidateIdentifier(req.TenantID, "tenant_id")
				if err != nil {
					writeDomainError(w, err)
					return
				}
				res, err := schedEng.MaterializeScheduledEntries(r.Context(), tID, time.Now().UTC(), req.Limit)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, res)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/scheduled/{id}/cancel", RequiresIdempotencyKey: true},
		opIdx: opCancelScheduled,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				schedEng, ok := eng.(ledger.ScheduleEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req cancelScheduleReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey, metrics)
				if !ok {
					return
				}
				res, err := schedEng.CancelScheduledEntry(r.Context(), req.TenantID, r.PathValue("id"), idemKey)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				if res.Replayed {
					w.Header().Set("X-Idempotent-Replay", "true")
				} else {
					w.Header().Set("X-Idempotent-Replay", "false")
				}
				writeJSON(w, http.StatusOK, res)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/audit/verify", RequiresIdempotencyKey: false},
		opIdx: opVerifyIntegrity,
		handler: func(eng ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				receipt, err := eng.VerifyIntegrity(r.Context(), resolveTenantQuery(r))
				if errors.Is(err, ledger.ErrIntegrityViolation) {
					writeJSON(w, http.StatusConflict, receipt)
					return
				}
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, receipt)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/audit/trial-balance", RequiresIdempotencyKey: false},
		opIdx: opTrialBalance,
		handler: func(eng ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				pitEng, ok := eng.(ledger.PointInTimeAuditEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				q := r.URL.Query()
				tbQuery := ledger.TrialBalanceQuery{TenantID: resolveTenantQuery(r)}
				if raw := strings.TrimSpace(q.Get("as_of_seq")); raw != "" {
					v, err := strconv.ParseUint(raw, 10, 64)
					if err != nil {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid as_of_seq query parameter")
						return
					}
					tbQuery.AsOfSeq = &v
				}
				if raw := strings.TrimSpace(q.Get("as_of_committed_at")); raw != "" {
					ts, err := time.Parse(time.RFC3339Nano, raw)
					if err != nil {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid as_of_committed_at RFC3339 timestamp")
						return
					}
					tbQuery.AsOfCommittedAt = &ts
				}
				if raw := strings.TrimSpace(q.Get("as_of_effective_at")); raw != "" {
					ts, err := time.Parse(time.RFC3339Nano, raw)
					if err != nil {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid as_of_effective_at RFC3339 timestamp")
						return
					}
					tbQuery.AsOfEffectiveAt = &ts
				}
				snap, err := pitEng.GetTrialBalanceAt(r.Context(), tbQuery)
				if errors.Is(err, ledger.ErrIntegrityViolation) {
					writeErr(w, http.StatusConflict, "integrity_violation", err.Error())
					return
				}
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, snap)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/audit/proof", RequiresIdempotencyKey: false},
		opIdx: opExportProof,
		handler: func(eng ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				pitEng, ok := eng.(ledger.PointInTimeAuditEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				q := r.URL.Query()
				rawSeq := strings.TrimSpace(q.Get("seq"))
				if rawSeq == "" {
					writeErr(w, http.StatusBadRequest, "bad_request", "seq query parameter is required")
					return
				}
				seq, err := strconv.ParseUint(rawSeq, 10, 64)
				if err != nil || seq == 0 {
					writeErr(w, http.StatusBadRequest, "bad_request", "invalid seq query parameter")
					return
				}
				var upToSeq uint64
				if raw := strings.TrimSpace(q.Get("up_to_seq")); raw != "" {
					v, err := strconv.ParseUint(raw, 10, 64)
					if err != nil || v == 0 {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid up_to_seq query parameter")
						return
					}
					upToSeq = v
				}
				var anchorSeq uint64
				if raw := strings.TrimSpace(q.Get("anchor_seq")); raw != "" {
					v, err := strconv.ParseUint(raw, 10, 64)
					if err != nil || v == 0 {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid anchor_seq query parameter")
						return
					}
					anchorSeq = v
				}
				bundle, err := pitEng.ExportAuditProof(r.Context(), ledger.AuditProofRequest{
					TenantID:  resolveTenantQuery(r),
					Seq:       seq,
					UpToSeq:   upToSeq,
					AnchorSeq: anchorSeq,
				})
				if errors.Is(err, ledger.ErrIntegrityViolation) {
					writeErr(w, http.StatusConflict, "integrity_violation", err.Error())
					return
				}
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, bundle)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodGet, Path: "/v1/outbox", RequiresIdempotencyKey: false},
		opIdx: opReadOutbox,
		handler: func(eng ledger.Engine, _ *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				obEng, ok := eng.(ledger.OutboxEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				q := r.URL.Query()
				req := ledger.OutboxReadRequest{
					TenantID:   resolveTenantQuery(r),
					ConsumerID: strings.TrimSpace(q.Get("consumer_id")),
				}
				if raw := strings.TrimSpace(q.Get("after_seq")); raw != "" {
					v, err := strconv.ParseUint(raw, 10, 64)
					if err != nil {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid after_seq query parameter")
						return
					}
					req.AfterSeq = v
				}
				if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
					v, err := strconv.Atoi(raw)
					if err != nil || v <= 0 {
						writeErr(w, http.StatusBadRequest, "bad_request", "invalid limit query parameter")
						return
					}
					req.Limit = v
				}
				if rawTypes := q["event_type"]; len(rawTypes) > 0 {
					for _, rt := range rawTypes {
						for _, part := range strings.Split(rt, ",") {
							if trimmed := strings.TrimSpace(part); trimmed != "" {
								req.EventTypes = append(req.EventTypes, trimmed)
							}
						}
					}
				}
				page, err := obEng.ReadOutbox(r.Context(), req)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, page)
			}
		},
	},
	{
		spec:  RouteSpec{Method: http.MethodPost, Path: "/v1/outbox/ack", RequiresIdempotencyKey: false},
		opIdx: opAckOutbox,
		handler: func(eng ledger.Engine, metrics *MetricsRegistry) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				obEng, ok := eng.(ledger.OutboxEngine)
				if !ok {
					writeDomainError(w, ledger.ErrNotImplemented)
					return
				}
				var req outboxAckReq
				if !decodeStrictJSON(w, r, &req, metrics) {
					return
				}
				cp, err := obEng.AckOutbox(r.Context(), req.TenantID, req.ConsumerID, req.AckSeq)
				if err != nil {
					writeDomainError(w, err)
					return
				}
				writeJSON(w, http.StatusOK, cp)
			}
		},
	},
}

// RegisteredRoutes returns the authoritative route table wired into NewHandlerWithOptions.
func RegisteredRoutes() []RouteSpec {
	out := make([]RouteSpec, len(routeBindings))
	for i, rb := range routeBindings {
		out[i] = rb.spec
	}
	return out
}

func NewHandler(eng ledger.Engine) http.Handler {
	return NewHandlerWithOptions(eng, Options{})
}

func NewHandlerWithOptions(eng ledger.Engine, opts Options) http.Handler {
	metrics := NewMetricsRegistry()
	mux := http.NewServeMux()

	for _, rb := range routeBindings {
		pattern := rb.spec.Method + " " + rb.spec.Path
		h := rb.handler(eng, metrics)
		opIdx := rb.opIdx
		if opIdx >= 0 {
			mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
				cw, ok := w.(*statusCaptureWriter)
				h(w, r)
				if ok {
					st := cw.status
					if st == 0 {
						st = http.StatusOK
					}
					replayed := cw.Header().Get("X-Idempotent-Replay") == "true"
					metrics.IncOperation(opIdx, statusToOutcome(st, replayed))
				}
			})
		} else {
			mux.HandleFunc(pattern, h)
		}
	}

	// enforceLoopbackAndCSRFGuards sits OUTSIDE the metrics middleware so rejected Host/Origin/
	// Sec-Fetch-Site requests increment only ledgerd_guard_rejections_total{reason}.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !enforceLoopbackAndCSRFGuards(w, r, opts, metrics) {
			return
		}
		start := time.Now()
		metrics.inFlight.Add(1)
		defer metrics.inFlight.Add(-1)

		_, matchedPattern := mux.Handler(r)
		cw := &statusCaptureWriter{ResponseWriter: w}
		mux.ServeHTTP(cw, r)
		st := cw.status
		if st == 0 {
			st = http.StatusOK
		}
		metrics.ObserveHTTP(r.Method, matchedPattern, st, time.Since(start))
	})
}
