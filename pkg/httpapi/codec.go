package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

const MaxBodyBytes int64 = 1 << 20 // 1 MiB hard request body cap

// ValidateListenAddr enforces Law 7 loopback-only default binding unless allowNonLoopback is set.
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
	case errors.Is(err, ledger.ErrAccountNotFound), errors.Is(err, ledger.ErrHoldNotFound):
		writeErr(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyConflict),
		errors.Is(err, ledger.ErrAccountExists),
		errors.Is(err, ledger.ErrHoldExists),
		errors.Is(err, ledger.ErrHoldNotActive):
		writeErr(w, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, ledger.ErrInsufficientFunds),
		errors.Is(err, ledger.ErrUnbalancedEntry),
		errors.Is(err, ledger.ErrCurrencyMismatch),
		errors.Is(err, ledger.ErrCaptureExceedsHold),
		errors.Is(err, ledger.ErrHoldExpired),
		errors.Is(err, ledger.ErrAmountOverflow):
		writeErr(w, http.StatusUnprocessableEntity, "unprocessable_entity", err.Error())
	case errors.Is(err, ledger.ErrInvalidInput), errors.Is(err, ledger.ErrInvalidAmount):
		writeErr(w, http.StatusBadRequest, "bad_request", err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, "internal_error", "internal ledger error")
	}
}

// decodeStrictJSON bounds body reads to MaxBodyBytes and uses UseNumber() so JSON floats or
// exponential numbers targeting int64 minor-unit fields are deterministically rejected.
func decodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	defer r.Body.Close()

	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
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
			writeErr(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return false
		}
		writeErr(w, http.StatusBadRequest, "bad_json", "unexpected trailing JSON tokens")
		return false
	}
	return true
}

func resolveIdempotencyKey(w http.ResponseWriter, r *http.Request, bodyKey string) (string, bool) {
	hdr := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	bKey := strings.TrimSpace(bodyKey)
	if hdr == "" && bKey == "" {
		writeErr(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header is required")
		return "", false
	}
	if hdr != "" && bKey != "" && hdr != bKey {
		writeErr(w, http.StatusBadRequest, "idempotency_key_mismatch", "Idempotency-Key header and body field disagree")
		return "", false
	}
	if hdr != "" {
		return hdr, true
	}
	return bKey, true
}

func resolveTenantQuery(r *http.Request) string {
	if q := strings.TrimSpace(r.URL.Query().Get("tenant_id")); q != "" {
		return q
	}
	return strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
}
