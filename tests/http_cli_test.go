package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func doJSONReq(t *testing.T, client *http.Client, method, url, idemKey, body string) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do(%s %s): %v", method, url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestHTTPAndCLISuite(t *testing.T) {
	if err := httpapi.ValidateListenAddr("127.0.0.1:8080", false); err != nil {
		t.Fatalf("expected 127.0.0.1:8080 to pass loopback guard, got %v", err)
	}
	if err := httpapi.ValidateListenAddr("[::1]:8080", false); err != nil {
		t.Fatalf("expected [::1]:8080 to pass loopback guard, got %v", err)
	}
	for _, bad := range []string{"0.0.0.0:8080", ":8080", "[::]:8080", "192.0.2.10:8080"} {
		if err := httpapi.ValidateListenAddr(bad, false); err == nil {
			t.Fatalf("expected non-loopback %q to be rejected without --allow-non-loopback", bad)
		}
	}

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "http_cli.db")
	store, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(httpapi.NewHandler(store))
	defer srv.Close()
	c := srv.Client()

	for _, payload := range []string{
		`{"tenant_id":"t_http","account_id":"acct_treasury","name":"Treasury","currency":"USD","normal_side":"debit_normal","enforce_non_negative":false}`,
		`{"tenant_id":"t_http","account_id":"acct_alice","name":"Alice","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`,
		`{"tenant_id":"t_http","account_id":"acct_bob","name":"Bob","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`,
	} {
		if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/accounts", "", payload); code != http.StatusCreated {
			t.Fatalf("POST /v1/accounts status=%d body=%s", code, out)
		}
	}

	// Verify POST /v1/accounts enforces (tenant_id, account_id) uniqueness (409) without Idempotency-Key.
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/accounts", "", `{"tenant_id":"t_http","account_id":"acct_alice","name":"Alice","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`); code != http.StatusConflict {
		t.Fatalf("expected 409 on duplicate POST /v1/accounts without Idempotency-Key, got %d %s", code, out)
	}

	// Loopback CSRF & DNS-rebinding guard tests:
	// (a) text/plain simple request -> 415 Unsupported Media Type.
	csrfReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/transfers", strings.NewReader(`{"tenant_id":"t_http","idempotency_key":"csrf-1","currency":"USD","legs":[]}`))
	csrfReq.Header.Set("Content-Type", "text/plain")
	if resp, err := c.Do(csrfReq); err != nil || resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 on text/plain POST, got resp=%v err=%v", resp, err)
	} else {
		_ = resp.Body.Close()
	}
	// (b) Cross-origin Origin header -> 403 Forbidden.
	origReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/transfers", strings.NewReader(`{}`))
	origReq.Header.Set("Content-Type", "application/json")
	origReq.Header.Set("Origin", "https://evil.example")
	if resp, err := c.Do(origReq); err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin Origin header, got resp=%v err=%v", resp, err)
	} else {
		_ = resp.Body.Close()
	}
	// (c) DNS-rebinding Host header -> 403 Forbidden.
	rebindReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/accounts/acct_alice/balances?tenant_id=t_http", nil)
	rebindReq.Host = "attacker.example"
	if resp, err := c.Do(rebindReq); err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on DNS-rebinding Host header, got resp=%v err=%v", resp, err)
	} else {
		_ = resp.Body.Close()
	}
	// (d) Missing Idempotency-Key HTTP header -> 400 Bad Request (missing_idempotency_key) across all 4 required endpoints.
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "", `{"tenant_id":"t_http","idempotency_key":"body-only","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":100},{"account_id":"acct_alice","direction":"credit","amount_minor":100}]}`); code != http.StatusBadRequest || !strings.Contains(string(out), `"missing_idempotency_key"`) {
		t.Fatalf("expected 400 missing_idempotency_key on POST /v1/transfers without header, got %d %s", code, out)
	}
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds", "", `{"tenant_id":"t_http","hold_id":"h_no_idem","debit_account_id":"acct_alice","credit_account_id":"acct_bob","currency":"USD","amount_minor":100,"expires_at":"`+time.Now().UTC().Add(10*time.Minute).Format(time.RFC3339Nano)+`"}`); code != http.StatusBadRequest || !strings.Contains(string(out), `"missing_idempotency_key"`) {
		t.Fatalf("expected 400 missing_idempotency_key on POST /v1/holds without header, got %d %s", code, out)
	}

	// Reject floating-point minor units (12.5 and 1e2) and > 1 MiB bodies.
	for _, floatBody := range []string{
		`{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":12.5},{"account_id":"acct_alice","direction":"credit","amount_minor":12.5}]}`,
		`{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":1e2},{"account_id":"acct_alice","direction":"credit","amount_minor":1e2}]}`,
	} {
		if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "bad-float", floatBody); code != http.StatusBadRequest {
			t.Fatalf("expected 400 for float JSON, got %d", code)
		}
	}
	bigPad := strings.Repeat("a", (1<<20)+64)
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "too-big", `{"tenant_id":"`+bigPad+`"}`); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on >1MiB body, got %d", code)
	}

	// Seed Alice $100.00 -> 201, replay -> 200, mutated -> 409, overdraft -> 422.
	seedBody := `{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":10000},{"account_id":"acct_alice","direction":"credit","amount_minor":10000}]}`
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", seedBody); code != http.StatusCreated {
		t.Fatalf("expected 201 on seed transfer, got %d", code)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", seedBody); code != http.StatusOK {
		t.Fatalf("expected 200 on idempotent replay, got %d", code)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", strings.ReplaceAll(seedBody, "10000", "9999")); code != http.StatusConflict {
		t.Fatalf("expected 409 on mutated Idempotency-Key, got %d", code)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-over", `{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_alice","direction":"debit","amount_minor":25000},{"account_id":"acct_bob","direction":"credit","amount_minor":25000}]}`); code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on overdraft, got %d", code)
	}

	// Hold $60 expiring in 20m: verify client-supplied as_of is rejected (400) and wall-clock sweep leaves unexpired hold intact.
	exp := time.Now().UTC().Add(20 * time.Minute).Format(time.RFC3339Nano)
	holdBody := `{"tenant_id":"t_http","hold_id":"h_http_1","debit_account_id":"acct_alice","credit_account_id":"acct_bob","currency":"USD","amount_minor":6000,"expires_at":"` + exp + `"}`
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds", "idem-h1", holdBody); code != http.StatusCreated {
		t.Fatalf("expected 201 on hold, got %d", code)
	}
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/h_http_1/capture", "", `{"tenant_id":"t_http","amount_minor":4000}`); code != http.StatusBadRequest || !strings.Contains(string(out), `"missing_idempotency_key"`) {
		t.Fatalf("expected 400 missing_idempotency_key on POST /v1/holds/{id}/capture without header, got %d %s", code, out)
	}
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/h_http_1/void", "", `{"tenant_id":"t_http"}`); code != http.StatusBadRequest || !strings.Contains(string(out), `"missing_idempotency_key"`) {
		t.Fatalf("expected 400 missing_idempotency_key on POST /v1/holds/{id}/void without header, got %d %s", code, out)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/sweep", "", `{"tenant_id":"t_http","as_of":"2099-01-01T00:00:00Z"}`); code != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting client as_of on HTTP sweep, got %d", code)
	}
	// POST /v1/holds/sweep succeeds (200 OK) without Idempotency-Key (uses internal deterministic sweep keys).
	if code, sBytes := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/sweep", "", `{"tenant_id":"t_http"}`); code != http.StatusOK || !strings.Contains(string(sBytes), `"swept":0`) {
		t.Fatalf("expected 0 swept for unexpired hold, got %d %s", code, sBytes)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/h_http_1/capture", "idem-cap1", `{"tenant_id":"t_http","amount_minor":4000}`); code != http.StatusCreated {
		t.Fatalf("expected 201 on capture, got %d", code)
	}

	code, balBytes := doJSONReq(t, c, http.MethodGet, srv.URL+"/v1/accounts/acct_alice/balances?tenant_id=t_http", "", "")
	var bal ledger.AccountBalance
	if code != http.StatusOK || json.Unmarshal(balBytes, &bal) != nil || bal.Available != 6_000 {
		t.Fatalf("expected Alice available 6000, got code=%d bal=%+v", code, bal)
	}
	if code, _ := doJSONReq(t, c, http.MethodGet, srv.URL+"/v1/audit/verify?tenant_id=t_http", "", ""); code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/audit/verify, got %d", code)
	}

	// CLI verify-chain passes with matching --expect-seq 2 and fails (exit 1) when --expect-seq 99 detects rollback.
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmdOK := exec.Command(goBin, "run", "../cmd/ledgerctl", "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--expect-seq", "2")
	var outBuf bytes.Buffer
	cmdOK.Stdout, cmdOK.Stderr = &outBuf, &outBuf
	if err := cmdOK.Run(); err != nil {
		t.Fatalf("ledgerctl verify-chain --expect-seq 2 failed: %v\n%s", err, outBuf.String())
	}
	cmdMismatch := exec.Command(goBin, "run", "../cmd/ledgerctl", "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--expect-seq", "99")
	if err := cmdMismatch.Run(); err == nil {
		t.Fatalf("expected ledgerctl verify-chain --expect-seq 99 to fail on anchor mismatch")
	}
}
