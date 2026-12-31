package tests

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

type openAPIOp struct {
	method  string
	path    string
	hasIdem bool
}

// parseOpenAPIRoutesStdlib parses info.version and every (method, path, hasIdempotencyKey)
// from api/openapi.yaml using Go stdlib only.
func parseOpenAPIRoutesStdlib(t *testing.T, yamlPath string) (string, map[string]openAPIOp) {
	t.Helper()
	f, err := os.Open(yamlPath)
	if err != nil {
		t.Fatalf("open %s: %v", yamlPath, err)
	}
	defer f.Close()

	ops := make(map[string]openAPIOp)
	var (
		infoVersion string
		section     string
		curPath     string
		curMethod   string
		inParams    bool
	)

	flushOp := func() {
		if curPath != "" && curMethod != "" {
			k := curMethod + " " + curPath
			if _, exists := ops[k]; !exists {
				ops[k] = openAPIOp{method: curMethod, path: curPath}
			}
		}
	}

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))

		if indent == 0 {
			flushOp()
			curPath, curMethod, inParams = "", "", false
			switch {
			case strings.HasPrefix(trimmed, "info:"):
				section = "info"
			case strings.HasPrefix(trimmed, "paths:"):
				section = "paths"
			default:
				section = "other"
			}
			continue
		}

		if section == "info" && indent == 2 && strings.HasPrefix(trimmed, "version:") {
			infoVersion = strings.TrimSpace(strings.TrimPrefix(trimmed, "version:"))
			infoVersion = strings.Trim(infoVersion, `"'`)
			continue
		}

		if section != "paths" {
			continue
		}

		switch {
		case indent == 2 && strings.HasPrefix(trimmed, "/") && strings.HasSuffix(trimmed, ":"):
			flushOp()
			curPath = strings.TrimSuffix(trimmed, ":")
			curMethod = ""
			inParams = false
		case indent == 4 && strings.HasSuffix(trimmed, ":"):
			m := strings.ToUpper(strings.TrimSuffix(trimmed, ":"))
			switch m {
			case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions:
				flushOp()
				curMethod = m
				inParams = false
				k := curMethod + " " + curPath
				ops[k] = openAPIOp{method: curMethod, path: curPath}
			}
		case indent == 6 && curMethod != "":
			inParams = trimmed == "parameters:"
		case indent >= 8 && curMethod != "" && inParams:
			if strings.Contains(trimmed, "#/components/parameters/IdempotencyKey") || strings.Contains(trimmed, "Idempotency-Key") {
				k := curMethod + " " + curPath
				op := ops[k]
				op.hasIdem = true
				ops[k] = op
			}
		}
	}
	flushOp()
	if err := sc.Err(); err != nil {
		t.Fatalf("scan %s: %v", yamlPath, err)
	}
	return infoVersion, ops
}

func TestOpenAPIParityAndLiveRouteProbes(t *testing.T) {
	root := findRepoRoot(t)
	specPath := filepath.Join(root, "api", "openapi.yaml")

	version, specOps := parseOpenAPIRoutesStdlib(t, specPath)
	if version != "1.1.0" {
		t.Fatalf("expected api/openapi.yaml info.version == 1.1.0, got %q", version)
	}

	registered := httpapi.RegisteredRoutes()
	if len(registered) != 20 {
		t.Fatalf("expected 20 registered routes, got %d", len(registered))
	}

	regMap := make(map[string]httpapi.RouteSpec, len(registered))
	for _, r := range registered {
		k := r.Method + " " + r.Path
		if _, dup := regMap[k]; dup {
			t.Fatalf("duplicate registered route %s", k)
		}
		regMap[k] = r
		specOp, ok := specOps[k]
		if !ok {
			t.Errorf("registered route %s missing from api/openapi.yaml", k)
			continue
		}
		if specOp.hasIdem != r.RequiresIdempotencyKey {
			t.Errorf("route %s Idempotency-Key mismatch: registered=%v openapi=%v", k, r.RequiresIdempotencyKey, specOp.hasIdem)
		}
	}
	for k := range specOps {
		if _, ok := regMap[k]; !ok {
			t.Errorf("api/openapi.yaml documents route %s not present in httpapi.RegisteredRoutes()", k)
		}
	}

	// Send a live HTTP request for every registered (Method, Path) to verify the handler is genuinely wired.
	ctx := context.Background()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "openapi_probe.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer store.Close()

	ts := httptest.NewServer(httpapi.NewHandler(store))
	defer ts.Close()
	client := ts.Client()

	for _, r := range registered {
		probePath := strings.ReplaceAll(r.Path, "{id}", "probe_id")
		var body io.Reader
		if r.Method == http.MethodPost {
			body = strings.NewReader(`{}`)
		}
		req, err := http.NewRequest(r.Method, ts.URL+probePath, body)
		if err != nil {
			t.Fatalf("NewRequest(%s %s): %v", r.Method, probePath, err)
		}
		if r.Method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("live probe %s %s: %v", r.Method, probePath, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode == http.StatusMethodNotAllowed {
			t.Errorf("route %s %s returned 405 Method Not Allowed (unwired handler)", r.Method, r.Path)
		}
		if resp.StatusCode == http.StatusNotFound && strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
			t.Errorf("route %s %s hit unmatched ServeMux 404 (%q)", r.Method, r.Path, strings.TrimSpace(string(raw)))
		}
	}
}
