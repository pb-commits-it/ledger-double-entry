package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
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
	ctlBin := filepath.Join(t.TempDir(), "ledgerctl")
	buildCmd := exec.Command(goBin, "build", "-o", ctlBin, "../cmd/ledgerctl")
	if bOut, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build ledgerctl: %v\n%s", err, string(bOut))
	}

	runCTL := func(stdinData []byte, args ...string) (int, string, string) {
		cmd := exec.Command(ctlBin, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if stdinData != nil {
			cmd.Stdin = bytes.NewReader(stdinData)
		}
		err := cmd.Run()
		rc := 0
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				rc = exitErr.ExitCode()
			} else {
				t.Fatalf("exec ledgerctl %v: %v", args, err)
			}
		}
		return rc, stdout.String(), stderr.String()
	}

	rc, outStr, errStr := runCTL(nil, "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--expect-seq", "2")
	if rc != 0 {
		t.Fatalf("ledgerctl verify-chain --expect-seq 2 failed rc=%d stderr=%s", rc, errStr)
	}
	var cliReceipt ledger.AuditReceipt
	if err := json.Unmarshal([]byte(outStr), &cliReceipt); err != nil || cliReceipt.MerkleRoot == "" {
		t.Fatalf("expected valid AuditReceipt with merkle_root, got out=%s err=%v", outStr, err)
	}
	if rc, _, _ := runCTL(nil, "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--expect-seq", "99"); rc != 1 {
		t.Fatalf("expected exit 1 on --expect-seq 99, got %d", rc)
	}

	// Add a 3rd entry + scheduled due entry so export-proof, verify-proof, outbox, trial-balance, and scheduled CLI commands are fully exercised.
	if code, _ := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/transfers", "idem-cli-3", `{"tenant_id":"t_http","currency":"USD","legs":[{"account_id":"acct_alice","direction":"debit","amount_minor":500},{"account_id":"acct_bob","direction":"credit","amount_minor":500}]}`); code != http.StatusCreated {
		t.Fatalf("expected 201 on 3rd transfer, got %d", code)
	}
	dueISO := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	if code, out := doJSONReq(t, c, http.MethodPost, srv.URL+"/v1/scheduled", "idem-cli-sch", `{"tenant_id":"t_http","schedule_id":"sch_cli_1","currency":"USD","effective_at":"`+dueISO+`","legs":[{"account_id":"acct_alice","direction":"debit","amount_minor":100},{"account_id":"acct_bob","direction":"credit","amount_minor":100}]}`); code != http.StatusCreated {
		t.Fatalf("expected 201 on /v1/scheduled, got %d %s", code, out)
	}
	if rc, outStr, errStr := runCTL(nil, "scheduled", "materialize", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http"); rc != 0 || !strings.Contains(outStr, `"posted":1`) {
		t.Fatalf("ledgerctl scheduled materialize failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}

	// Refresh merkle_root at head_seq=4.
	rc, outStr, errStr = runCTL(nil, "verify-chain", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http")
	if rc != 0 || json.Unmarshal([]byte(outStr), &cliReceipt) != nil || cliReceipt.HeadSeq != 4 {
		t.Fatalf("verify-chain at seq 4 failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}

	// Export proof for seq=2 with anchor_seq=2 (covered by anchor) and seq=4 with anchor_seq=2 (NOT covered by anchor).
	proof2Path := filepath.Join(t.TempDir(), "proof2.json")
	if rc, _, errStr := runCTL(nil, "export-proof", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--seq", "2", "--anchor-seq", "2", "--out", proof2Path); rc != 0 {
		t.Fatalf("export-proof seq=2 failed rc=%d err=%s", rc, errStr)
	}
	proof2Bytes, err := os.ReadFile(proof2Path)
	if err != nil {
		t.Fatalf("read proof2: %v", err)
	}
	var p2 ledger.AuditProofBundle
	if err := json.Unmarshal(proof2Bytes, &p2); err != nil {
		t.Fatalf("unmarshal proof2: %v", err)
	}

	// verify-proof --file <path> --expect-root <root> -> exit 0, ANCHORED.
	if rc, outStr, errStr := runCTL(nil, "verify-proof", "--file", proof2Path, "--expect-root", cliReceipt.MerkleRoot); rc != 0 || !strings.Contains(outStr, `"anchored":true`) {
		t.Fatalf("verify-proof --expect-root failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	// verify-proof --file - --expect-root <root> with explicit stdin pipe -> exit 0, ANCHORED.
	if rc, outStr, errStr := runCTL(proof2Bytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 0 || !strings.Contains(outStr, `"anchored":true`) {
		t.Fatalf("verify-proof stdin failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	// verify-proof without trusted root -> fails closed exit 3, UNANCHORED.
	if rc, outStr, _ := runCTL(nil, "verify-proof", "--file", proof2Path); rc != 3 || !strings.Contains(outStr, `"status":"UNANCHORED"`) {
		t.Fatalf("expected exit 3 UNANCHORED without trusted root, got rc=%d out=%s", rc, outStr)
	}
	// verify-proof --allow-unanchored -> exit 0, UNANCHORED, verified=false.
	if rc, outStr, _ := runCTL(nil, "verify-proof", "--file", proof2Path, "--allow-unanchored"); rc != 0 || !strings.Contains(outStr, `"status":"UNANCHORED"`) || !strings.Contains(outStr, `"verified":false`) {
		t.Fatalf("expected exit 0 UNANCHORED with --allow-unanchored, got rc=%d out=%s", rc, outStr)
	}
	// verify-proof --expect-anchor-root when seq (2) <= anchor_seq (2) -> exit 0, ANCHORED.
	if rc, outStr, errStr := runCTL(nil, "verify-proof", "--file", proof2Path, "--expect-anchor-root", p2.AnchorMerkleRoot, "--expect-anchor-seq", "2"); rc != 0 || !strings.Contains(outStr, `"anchored":true`) {
		t.Fatalf("expected exit 0 ANCHORED for seq<=anchor_seq, got rc=%d out=%s err=%s", rc, outStr, errStr)
	}

	// Export seq=4 with anchor_seq=2 -> --expect-anchor-root alone MUST exit 3 (UNANCHORED).
	proof4Path := filepath.Join(t.TempDir(), "proof4.json")
	if rc, _, errStr := runCTL(nil, "export-proof", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--seq", "4", "--anchor-seq", "2", "--out", proof4Path); rc != 0 {
		t.Fatalf("export-proof seq=4 failed rc=%d err=%s", rc, errStr)
	}
	if rc, outStr, _ := runCTL(nil, "verify-proof", "--file", proof4Path, "--expect-anchor-root", p2.AnchorMerkleRoot); rc != 3 || !strings.Contains(outStr, `"status":"UNANCHORED"`) {
		t.Fatalf("expected exit 3 UNANCHORED for seq=4 > anchor_seq=2, got rc=%d out=%s", rc, outStr)
	}

	// Tampered proof -> exit 1, INVALID.
	tamperedBytes := bytes.Replace(proof2Bytes, []byte(`"amount_minor": 4000`), []byte(`"amount_minor": 4001`), 1)
	if rc, outStr, _ := runCTL(tamperedBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) {
		t.Fatalf("expected exit 1 INVALID on tampered proof, got rc=%d out=%s", rc, outStr)
	}

	// Genuine effective-dated proof (seq=4 materialized scheduled entry) verifies with --expect-root.
	proof4Bytes, err := os.ReadFile(proof4Path)
	if err != nil {
		t.Fatalf("read proof4: %v", err)
	}
	var p4 ledger.AuditProofBundle
	if err := json.Unmarshal(proof4Bytes, &p4); err != nil || p4.Entry.EffectiveAt == nil {
		t.Fatalf("expected proof4 to have effective_at, got p4=%+v err=%v", p4, err)
	}
	if rc, outStr, errStr := runCTL(proof4Bytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 0 || !strings.Contains(outStr, `"status":"ANCHORED"`) {
		t.Fatalf("expected genuine proof4 ANCHORED exit 0, got rc=%d out=%s err=%s", rc, outStr, errStr)
	}

	// Forging entry.committed_at MUST exit 1 INVALID (never ANCHORED).
	forgedCommitted := p4
	forgedCommitted.Entry.CommittedAt = time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC)
	forgedCommittedBytes, _ := json.MarshalIndent(forgedCommitted, "", "  ")
	if rc, outStr, _ := runCTL(forgedCommittedBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) || strings.Contains(outStr, `"status":"ANCHORED"`) {
		t.Fatalf("expected exit 1 INVALID on forged committed_at, got rc=%d out=%s", rc, outStr)
	}

	// Forging entry.effective_at MUST exit 1 INVALID (never ANCHORED).
	forgedEff := p4
	badEff := time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC)
	forgedEff.Entry.EffectiveAt = &badEff
	forgedEffBytes, _ := json.MarshalIndent(forgedEff, "", "  ")
	if rc, outStr, _ := runCTL(forgedEffBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) || strings.Contains(outStr, `"status":"ANCHORED"`) {
		t.Fatalf("expected exit 1 INVALID on forged effective_at, got rc=%d out=%s", rc, outStr)
	}

	// Stripping entry.effective_at from an effective-dated proof MUST exit 1 INVALID.
	strippedEff := p4
	strippedEff.Entry.EffectiveAt = nil
	strippedEffBytes, _ := json.MarshalIndent(strippedEff, "", "  ")
	if rc, outStr, _ := runCTL(strippedEffBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) {
		t.Fatalf("expected exit 1 INVALID on stripped effective_at, got rc=%d out=%s", rc, outStr)
	}

	// Injecting spurious entry.effective_at onto a non-effective-dated proof (seq=2) MUST exit 1 INVALID.
	spuriousEff := p2
	spuriousEff.Entry.EffectiveAt = &badEff
	spuriousEffBytes, _ := json.MarshalIndent(spuriousEff, "", "  ")
	if rc, outStr, _ := runCTL(spuriousEffBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) {
		t.Fatalf("expected exit 1 INVALID on spurious effective_at, got rc=%d out=%s", rc, outStr)
	}

	// Duplicate JSON keys (forged first, genuine second) MUST exit 1 INVALID.
	dupCommittedBytes := bytes.Replace(
		proof4Bytes,
		[]byte(`"committed_at":`),
		[]byte(`"committed_at": "2031-01-01T00:00:00Z", "committed_at":`),
		1,
	)
	if bytes.Equal(dupCommittedBytes, proof4Bytes) {
		t.Fatalf("expected committed_at replacement to mutate proof4Bytes")
	}
	if rc, outStr, _ := runCTL(dupCommittedBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) {
		t.Fatalf("expected exit 1 INVALID on duplicate committed_at key, got rc=%d out=%s", rc, outStr)
	}
	dupMetaBytes := bytes.Replace(
		proof4Bytes,
		[]byte(`"_effective_at":`),
		[]byte(`"_effective_at": "1999-12-31T00:00:00Z", "_effective_at":`),
		1,
	)
	if bytes.Equal(dupMetaBytes, proof4Bytes) {
		t.Fatalf("expected _effective_at replacement to mutate proof4Bytes")
	}
	if rc, outStr, _ := runCTL(dupMetaBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) {
		t.Fatalf("expected exit 1 INVALID on duplicate _effective_at metadata key, got rc=%d out=%s", rc, outStr)
	}

	// Case-variant, Unicode-folded, and unknown shadow keys MUST exit 1 INVALID (never ANCHORED).
	p4CompactBytes, err := json.Marshal(p4)
	if err != nil {
		t.Fatalf("marshal compact p4: %v", err)
	}
	if rc, outStr, errStr := runCTL(p4CompactBytes, "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 0 || !strings.Contains(outStr, `"status":"ANCHORED"`) {
		t.Fatalf("expected compact genuine p4 ANCHORED exit 0, got rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	p4Compact := string(p4CompactBytes)
	p4CommittedStr := p4.Entry.CommittedAt.Format(time.RFC3339Nano)
	p4EffectiveStr := p4.Entry.EffectiveAt.Format(time.RFC3339Nano)
	p4LegsBytes, _ := json.Marshal(p4.Entry.Legs)
	p4LegsStr := string(p4LegsBytes)
	p4MetaBytes, _ := json.Marshal(p4.Entry.MetadataJSON)
	p4MetaStr := string(p4MetaBytes)
	forgedLegsStr := `[{"account_id":"acct_alice","direction":"debit","amount_minor":999999},{"account_id":"acct_bob","direction":"credit","amount_minor":999999}]`
	forgedMetaStr := `{"_effective_at":"1999-12-31T00:00:00Z","memo":"forged"}`

	replaceOnce := func(src, oldSub, newSub string) string {
		t.Helper()
		if !strings.Contains(src, oldSub) {
			t.Fatalf("proof4 fixture missing substring %q", oldSub)
		}
		return strings.Replace(src, oldSub, newSub, 1)
	}

	cliShadowVariants := []struct {
		name    string
		payload string
	}{
		{
			name: "Committed_At",
			payload: replaceOnce(p4Compact,
				fmt.Sprintf(`"committed_at":%q`, p4CommittedStr),
				fmt.Sprintf(`"committed_at":"2031-01-01T00:00:00Z","Committed_At":%q`, p4CommittedStr),
			),
		},
		{
			name: "Effective_At",
			payload: replaceOnce(p4Compact,
				fmt.Sprintf(`"effective_at":%q`, p4EffectiveStr),
				fmt.Sprintf(`"effective_at":"1999-12-31T00:00:00Z","Effective_At":%q`, p4EffectiveStr),
			),
		},
		{
			name: "Legs",
			payload: replaceOnce(p4Compact,
				`"legs":`+p4LegsStr,
				`"legs":`+forgedLegsStr+`,"Legs":`+p4LegsStr,
			),
		},
		{
			name: "unicode_long_s_legs",
			payload: replaceOnce(p4Compact,
				`"legs":`+p4LegsStr,
				`"legs":`+forgedLegsStr+`,"legſ":`+p4LegsStr,
			),
		},
		{
			name: "escaped_unicode_long_s_legs",
			payload: replaceOnce(p4Compact,
				`"legs":`+p4LegsStr,
				`"legs":`+forgedLegsStr+`,"leg\u017f":`+p4LegsStr,
			),
		},
		{
			name: "Metadata",
			payload: replaceOnce(p4Compact,
				`"metadata":`+p4MetaStr,
				`"metadata":`+forgedMetaStr+`,"Metadata":`+p4MetaStr,
			),
		},
		{
			name: "all_four_display_fields_shadowed",
			payload: func() string {
				s := replaceOnce(p4Compact,
					fmt.Sprintf(`"committed_at":%q`, p4CommittedStr),
					fmt.Sprintf(`"committed_at":"2031-01-01T00:00:00Z","Committed_At":%q`, p4CommittedStr),
				)
				s = replaceOnce(s,
					fmt.Sprintf(`"effective_at":%q`, p4EffectiveStr),
					fmt.Sprintf(`"effective_at":"1999-12-31T00:00:00Z","Effective_At":%q`, p4EffectiveStr),
				)
				s = replaceOnce(s,
					`"legs":`+p4LegsStr,
					`"legs":`+forgedLegsStr+`,"legſ":`+p4LegsStr,
				)
				return replaceOnce(s,
					`"metadata":`+p4MetaStr,
					`"metadata":`+forgedMetaStr+`,"Metadata":`+p4MetaStr,
				)
			}(),
		},
		{
			name: "Root_Hash_unknown_top_level",
			payload: replaceOnce(p4Compact,
				`"proof_version":"v1"`,
				`"proof_version":"v1","Root_Hash":"`+cliReceipt.MerkleRoot+`"`,
			),
		},
		{
			name: "Merkle_Root_shadow",
			payload: replaceOnce(p4Compact,
				fmt.Sprintf(`"merkle_root":%q`, cliReceipt.MerkleRoot),
				fmt.Sprintf(`"merkle_root":"%s","Merkle_Root":%q`, strings.Repeat("0", 64), cliReceipt.MerkleRoot),
			),
		},
		{
			name: "Amount_Minor_leg_shadow",
			payload: replaceOnce(p4Compact,
				`"amount_minor":100`,
				`"amount_minor":999999,"Amount_Minor":100`,
			),
		},
		{
			name: "Sibling_Hash_proof_step_shadow",
			payload: replaceOnce(p4Compact,
				fmt.Sprintf(`"sibling_hash":%q`, p4.InclusionProof[0].SiblingHash),
				fmt.Sprintf(`"sibling_hash":"%s","Sibling_Hash":%q`, strings.Repeat("a", 64), p4.InclusionProof[0].SiblingHash),
			),
		},
		{
			name: "folded_effective_at_inside_metadata",
			payload: replaceOnce(p4Compact,
				`"metadata":`+p4MetaStr,
				fmt.Sprintf(`"metadata":{"_effective_at":"1999-12-31T00:00:00Z","_Effective_At":%q}`, p4EffectiveStr),
			),
		},
		{
			name:    "trailing_json_tokens",
			payload: p4Compact + ` {"extra":1}`,
		},
	}
	for _, sv := range cliShadowVariants {
		if rc, outStr, _ := runCTL([]byte(sv.payload), "verify-proof", "--file", "-", "--expect-root", cliReceipt.MerkleRoot); rc != 1 || !strings.Contains(outStr, `"status":"INVALID"`) || strings.Contains(outStr, `"status":"ANCHORED"`) {
			t.Fatalf("shadow-key variant %s MUST exit 1 INVALID, got rc=%d out=%s", sv.name, rc, outStr)
		}
	}

	// CLI outbox read (json & table) + outbox ack + trial-balance --as-of-seq --format table + version.
	if rc, outStr, errStr := runCTL(nil, "outbox", "read", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--limit", "5"); rc != 0 || !strings.Contains(outStr, `"events":[`) {
		t.Fatalf("outbox read json failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	if rc, outStr, errStr := runCTL(nil, "outbox", "read", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--format", "table", "--limit", "5"); rc != 0 || !strings.Contains(outStr, "EVENT_SEQ") {
		t.Fatalf("outbox read table failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	if rc, outStr, errStr := runCTL(nil, "outbox", "ack", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--consumer", "cli-c1", "--ack-seq", "3"); rc != 0 || !strings.Contains(outStr, `"last_acked_seq":3`) {
		t.Fatalf("outbox ack failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	if rc, outStr, errStr := runCTL(nil, "trial-balance", "--driver", "sqlite", "--dsn", dbPath, "--tenant", "t_http", "--as-of-seq", "1", "--format", "table"); rc != 0 || !strings.Contains(outStr, "POSTED_NORMAL") || !strings.Contains(outStr, "acct_alice") {
		t.Fatalf("trial-balance table failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}
	if rc, outStr, errStr := runCTL(nil, "version"); rc != 0 || !strings.Contains(outStr, `"version":"0.2.0"`) || !strings.Contains(outStr, `"api_version":"1.1.0"`) {
		t.Fatalf("version failed: rc=%d out=%s err=%s", rc, outStr, errStr)
	}

	// HTTP /metrics and /v1/metrics return 200 OK.
	if code, body := doJSONReq(t, c, http.MethodGet, srv.URL+"/metrics", "", ""); code != http.StatusOK || !strings.Contains(string(body), "ledgerd_build_info") {
		t.Fatalf("GET /metrics failed: code=%d body=%s", code, body)
	}
	if code, body := doJSONReq(t, c, http.MethodGet, srv.URL+"/v1/metrics", "", ""); code != http.StatusOK || !strings.Contains(string(body), `"version":"0.2.0"`) {
		t.Fatalf("GET /v1/metrics failed: code=%d body=%s", code, body)
	}

	// v0.2 --v02-mix small SIGKILL chaos smoke run.
	smokeRep, err := chaos.Run(ctx, chaos.Config{
		Driver:        "sqlite",
		DSN:           filepath.Join(t.TempDir(), "v02_smoke.db"),
		TenantID:      "t_v02_smoke",
		Txns:          300,
		Workers:       8,
		SigkillCycles: 2,
		Wallets:       8,
		EnableV02Mix:  true,
	})
	if err != nil {
		t.Fatalf("v0.2 chaos smoke failed: %v", err)
	}
	if !smokeRep.Verified || smokeRep.FXConversionsPosted == 0 || smokeRep.BatchesPosted == 0 || smokeRep.BatchEntriesPosted == 0 || smokeRep.OutboxEventsVerified == 0 || smokeRep.OutboxGaps != 0 || smokeRep.MerkleProofsVerified != 3 {
		t.Fatalf("unexpected v0.2 smoke report: %+v", smokeRep)
	}
}
