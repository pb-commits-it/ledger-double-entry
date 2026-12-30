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
		WriteTimeout:      30 * time.Second,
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

func NewHandler(eng ledger.Engine) http.Handler {
	return NewHandlerWithOptions(eng, Options{})
}

func NewHandlerWithOptions(eng ledger.Engine, opts Options) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("POST /v1/accounts", func(w http.ResponseWriter, r *http.Request) {
		var req ledger.CreateAccountReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		acct, err := eng.CreateAccount(r.Context(), req)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, acct)
	})

	mux.HandleFunc("GET /v1/accounts/{id}/balances", func(w http.ResponseWriter, r *http.Request) {
		bal, err := eng.GetBalance(r.Context(), resolveTenantQuery(r), r.PathValue("id"))
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, bal)
	})

	mux.HandleFunc("POST /v1/transfers", func(w http.ResponseWriter, r *http.Request) {
		var req transferReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/holds", func(w http.ResponseWriter, r *http.Request) {
		var req holdReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/holds/{id}/capture", func(w http.ResponseWriter, r *http.Request) {
		var req captureReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/holds/{id}/void", func(w http.ResponseWriter, r *http.Request) {
		var req voidReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
		if !ok {
			return
		}
		entry, err := eng.VoidHold(r.Context(), req.TenantID, r.PathValue("id"), idemKey)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeEntryOutcome(w, entry)
	})

	mux.HandleFunc("POST /v1/holds/sweep", func(w http.ResponseWriter, r *http.Request) {
		var req sweepReq
		if !decodeStrictJSON(w, r, &req) {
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
	})

	mux.HandleFunc("POST /v1/fx/convert", func(w http.ResponseWriter, r *http.Request) {
		fxEng, ok := eng.(ledger.FXEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req fxConvertReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/batches", func(w http.ResponseWriter, r *http.Request) {
		batchEng, ok := eng.(ledger.BatchEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req batchReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/scheduled", func(w http.ResponseWriter, r *http.Request) {
		schedEng, ok := eng.(ledger.ScheduleEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req scheduleReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("POST /v1/scheduled/materialize", func(w http.ResponseWriter, r *http.Request) {
		schedEng, ok := eng.(ledger.ScheduleEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req materializeReq
		if !decodeStrictJSON(w, r, &req) {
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
	})

	mux.HandleFunc("POST /v1/scheduled/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		schedEng, ok := eng.(ledger.ScheduleEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req cancelScheduleReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		idemKey, ok := resolveIdempotencyKey(w, r, req.IdempotencyKey)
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
	})

	mux.HandleFunc("GET /v1/audit/verify", func(w http.ResponseWriter, r *http.Request) {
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
	})

	mux.HandleFunc("GET /v1/audit/trial-balance", func(w http.ResponseWriter, r *http.Request) {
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
	})

	mux.HandleFunc("GET /v1/audit/proof", func(w http.ResponseWriter, r *http.Request) {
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
	})

	mux.HandleFunc("GET /v1/outbox", func(w http.ResponseWriter, r *http.Request) {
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
	})

	mux.HandleFunc("POST /v1/outbox/ack", func(w http.ResponseWriter, r *http.Request) {
		obEng, ok := eng.(ledger.OutboxEngine)
		if !ok {
			writeDomainError(w, ledger.ErrNotImplemented)
			return
		}
		var req outboxAckReq
		if !decodeStrictJSON(w, r, &req) {
			return
		}
		cp, err := obEng.AckOutbox(r.Context(), req.TenantID, req.ConsumerID, req.AckSeq)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, cp)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !enforceLoopbackAndCSRFGuards(w, r, opts) {
			return
		}
		mux.ServeHTTP(w, r)
	})
}
