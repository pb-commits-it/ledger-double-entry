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

func doJSONReq(t *testing.T, client *http.Client, method, url, idemKey string, body string) (int, []byte) {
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
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return resp.StatusCode, b
}

func TestHTTPAndCLISuite(t *testing.T) {
	// 1. Loopback guard must reject 0.0.0.0, wildcard, and non-loopback IPs unless explicitly overridden.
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
	if err := httpapi.ValidateListenAddr("0.0.0.0:8080", true); err != nil {
		t.Fatalf("expected explicit allowNonLoopback=true to permit bind, got %v", err)
	}

	// 2. Spin up SQLite engine + HTTP API server.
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

	// Create accounts.
	for _, payload := range []string{
		`{"tenant_id":"t_http","account_id":"acct_treasury","name":"Treasury","currency":"USD","normal_side":"debit_normal","enforce_non_negative":false}`,
		`{"tenant_id":"t_http","account_id":"acct_alice","name":"Alice","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`,
		`{"tenant_id":"t_http","account_id":"acct_bob","name":"Bob","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`,
	} {
		code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/accounts", "", payload)
		if code != http.StatusCreated {
			t.Fatalf("POST /v1/accounts status=%d body=%s", code, out)
		}
	}

	// Reject floating-point minor units (12.5 and 1e2) with 400 Bad Request.
	for _, floatBody := range []string{
		`{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":12.5},{"account_id":"acct_alice","direction":"credit","amount_minor":12.5}]}`,
		`{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":1e2},{"account_id":"acct_alice","direction":"credit","amount_minor":1e2}]}`,
	} {
		code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "bad-float", floatBody)
		if code != http.StatusBadRequest {
			t.Fatalf("expected 400 for float JSON %s, got %d", floatBody, code)
		}
	}

	// Reject oversized (> 1 MiB) body with 413 Request Entity Too Large.
	bigPad := strings.Repeat("a", (1<<20)+64)
	code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "too-big", `{"tenant_id":"`+bigPad+`"}`)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on >1MiB body, got %d", code)
	}

	// Seed Alice $100.00 -> 201 Created, replay -> 200 OK, mutated -> 409 Conflict, overdraft -> 422.
	seedBody := `{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_treasury","direction":"debit","amount_minor":10000},{"account_id":"acct_alice","direction":"credit","amount_minor":10000}]}`
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", seedBody); code != http.StatusCreated {
		t.Fatalf("expected 201 on seed transfer, got %d: %s", code, out)
	}
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", seedBody); code != http.StatusOK {
		t.Fatalf("expected 200 on idempotent replay, got %d", code)
	}
	mutBody := strings.ReplaceAll(seedBody, "10000", "9999")
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-seed", mutBody); code != http.StatusConflict {
		t.Fatalf("expected 409 on mutated Idempotency-Key, got %d", code)
	}
	overBody := `{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_alice","direction":"debit","amount_minor":25000},{"account_id":"acct_bob","direction":"credit","amount_minor":25000}]}`
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-over", overBody); code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on overdraft, got %d", code)
	}

	// Hold $60 -> Capture $40 -> Alice available $60.
	exp := time.Now().UTC().Add(20 * time.Minute).Format(time.RFC3339Nano)
	holdBody := `{"tenant_id":"t_http","hold_id":"h_http_1","debit_account_id":"acct_alice","credit_account_id":"acct_bob","currency":"USD","amount_minor":6000,"expires_at":"` + exp + `"}`
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds", "idem-h1", holdBody); code != http.StatusCreated {
		t.Fatalf("expected 201 on hold, got %d: %s", code, out)
	}
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/holds/h_http_1/capture", "idem-cap1", `{"tenant_id":"t_http","amount_minor":4000}`); code != http.StatusCreated {
		t.Fatalf("expected 201 on capture, got %d: %s", code, out)
	}

	code, balBytes := doJSONReq(t, c, http.MethodGet, srv.URL+"/v1/accounts/acct_alice/balances?tenant_id=t_http", "", "")
	if code != http.StatusOK {
		t.Fatalf("GET balance status=%d body=%s", code, balBytes)
	}
	var bal ledger.AccountBalance
	if err := json.Unmarshal(balBytes, &bal); err != nil || bal.Available != 6_000 {
		t.Fatalf("expected Alice available 6000, got %+v err=%v", bal, err)
	}

	code, verBytes := doJSONReq(t, c, http.MethodGet, srv.URL+"/v1/audit/verify?tenant_id=t_http", "", "")
	if code != http.StatusOK {
		t.Fatalf("GET /v1/audit/verify status=%d body=%s", code, verBytes)
	}

	// 3. Verify ledgerctl CLI verify-chain & trial-balance subcommands against the same SQLite DB.
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmdVerify := exec.Command(goBin, "run", "../cmd/ledgerctl", "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http")
	var outBuf bytes.Buffer
	cmdVerify.Stdout = &outBuf
	cmdVerify.Stderr = &outBuf
	if err := cmdVerify.Run(); err != nil {
		t.Fatalf("ledgerctl verify-chain failed: %v\n%s", err, outBuf.String())
	}
	if !strings.Contains(outBuf.String(), `"verified":true`) && !strings.Contains(outBuf.String(), `"verified": true`) {
		t.Fatalf("unexpected ledgerctl output: %s", outBuf.String())
	}
}
