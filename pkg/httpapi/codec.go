package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"slices"
	"strings"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

const MaxBodyBytes int64 = 1 << 20 // 1 MiB hard request body cap

// ValidateListenAddr enforces loopback-only default binding unless allowNonLoopback is set.
func ValidateListenAddr(addr string, allowNonLoopback bool) error {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if allowNonLoopback {
		return nil
	}
	if host == "" {
		return fmt.Errorf("refusing wildcard listen address %q without --allow-non-loopback", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("refusing non-loopback listen address %q without --allow-non-loopback", addr)
	}
	return nil
}

func isLoopbackHostHeader(rawHost string) bool {
	h := strings.TrimSpace(rawHost)
	if h == "" {
		return false
	}
	if splitHost, _, err := net.SplitHostPort(h); err == nil {
		h = splitHost
	} else if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// enforceLoopbackAndCSRFGuards blocks DNS-rebinding Host headers and cross-origin browser CSRF.
func enforceLoopbackAndCSRFGuards(w http.ResponseWriter, r *http.Request, opts Options, metrics *MetricsRegistry) bool {
	if !opts.AllowNonLoopback && !isLoopbackHostHeader(r.Host) {
		metrics.IncGuardRejection(guardForbiddenHost)
		writeErr(w, http.StatusForbidden, "forbidden_host", "Host header must be loopback (127.0.0.1, [::1], or localhost)")
		return false
	}
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		metrics.IncGuardRejection(guardCrossSite)
		writeErr(w, http.StatusForbidden, "forbidden_origin", "cross-site browser requests are prohibited")
		return false
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		if !slices.Contains(opts.AllowedOrigins, origin) {
			metrics.IncGuardRejection(guardForbiddenOrigin)
			writeErr(w, http.StatusForbidden, "forbidden_origin", "Origin header is not allowlisted")
			return false
		}
	}
	return true
}

type apiError struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, apiError{Error: msg, Code: code})
}

func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ledger.ErrAccountNotFound),
		errors.Is(err, ledger.ErrHoldNotFound),
		errors.Is(err, ledger.ErrScheduleNotFound),
		errors.Is(err, ledger.ErrSequenceOutOfRange):
		writeErr(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyConflict),
		errors.Is(err, ledger.ErrAccountExists),
		errors.Is(err, ledger.ErrHoldExists),
		errors.Is(err, ledger.ErrHoldNotActive),
		errors.Is(err, ledger.ErrScheduleExists),
		errors.Is(err, ledger.ErrScheduleNotPending):
		writeErr(w, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, ledger.ErrInsufficientFunds),
		errors.Is(err, ledger.ErrUnbalancedEntry),
		errors.Is(err, ledger.ErrCurrencyMismatch),
		errors.Is(err, ledger.ErrCaptureExceedsHold),
		errors.Is(err, ledger.ErrHoldExpired),
		errors.Is(err, ledger.ErrAmountOverflow),
		errors.Is(err, ledger.ErrOutboxSeqOutOfRange):
		writeErr(w, http.StatusUnprocessableEntity, "unprocessable_entity", err.Error())
	case errors.Is(err, ledger.ErrInvalidInput), errors.Is(err, ledger.ErrInvalidAmount):
		writeErr(w, http.StatusBadRequest, "bad_request", err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, "internal_error", "internal ledger error")
	}
}

// decodeStrictJSON enforces Content-Type: application/json, bounds body reads to MaxBodyBytes,
// and uses UseNumber() so JSON floats targeting int64 fields are deterministically rejected.
func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any, metrics *MetricsRegistry) bool {
	mt, _, ctErr := mime.ParseMediaType(strings.TrimSpace(r.Header.Get("Content-Type")))
	if ctErr != nil || !strings.EqualFold(mt, "application/json") {
		metrics.IncGuardRejection(guardUnsupportedMediaType)
		writeErr(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	defer r.Body.Close()

	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			metrics.IncGuardRejection(guardPayloadTooLarge)
			writeErr(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return false
		}
		writeErr(w, http.StatusBadRequest, "bad_json", fmt.Sprintf("invalid JSON payload: %v", err))
		return false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			metrics.IncGuardRejection(guardPayloadTooLarge)
			writeErr(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return false
		}
		writeErr(w, http.StatusBadRequest, "bad_json", "unexpected trailing JSON tokens")
		return false
	}
	return true
}

// resolveIdempotencyKey strictly requires the Idempotency-Key HTTP header (body-only keys are
// rejected so cross-origin simple requests cannot bypass CORS preflight).
func resolveIdempotencyKey(w http.ResponseWriter, r *http.Request, bodyKey string, metrics *MetricsRegistry) (string, bool) {
	hdr := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if hdr == "" {
		metrics.IncGuardRejection(guardMissingIdempotencyKey)
		writeErr(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key HTTP header is required")
		return "", false
	}
	bKey := strings.TrimSpace(bodyKey)
	if bKey != "" && hdr != bKey {
		writeErr(w, http.StatusBadRequest, "idempotency_key_mismatch", "Idempotency-Key header and body field disagree")
		return "", false
	}
	return hdr, true
}

func resolveTenantQuery(r *http.Request) string {
	if q := strings.TrimSpace(r.URL.Query().Get("tenant_id")); q != "" {
		return q
	}
	return strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
}
