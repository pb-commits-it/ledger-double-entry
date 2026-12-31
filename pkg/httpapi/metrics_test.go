package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/httpapi"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger/sqlite"
)

func parsePrometheusSeries(t *testing.T, body string) map[string]float64 {
	t.Helper()
	series := make(map[string]float64)
	for _, rawLine := range strings.Split(body, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		sp := strings.LastIndexByte(line, ' ')
		if sp <= 0 {
			t.Fatalf("malformed Prometheus metric line: %q", line)
		}
		key := line[:sp]
		val, err := strconv.ParseFloat(line[sp+1:], 64)
		if err != nil {
			t.Fatalf("invalid Prometheus numeric value on line %q: %v", line, err)
		}
		series[key] = val
	}
	return series
}

func TestClosedEnumMetricsPrometheusAndGuardIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "metrics.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer store.Close()

	ts := httptest.NewServer(httpapi.NewHandler(store))
	defer ts.Close()
	c := ts.Client()

	// Exercise valid routes: GET /healthz + POST /v1/accounts.
	resp, err := c.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()

	acctBody := `{"tenant_id":"t_m","account_id":"acct_1","name":"A1","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}`
	resp, err = c.Post(ts.URL+"/v1/accounts", "application/json", strings.NewReader(acctBody))
	if err != nil {
		t.Fatalf("POST /v1/accounts: %v", err)
	}
	_ = resp.Body.Close()

	// Warm the (OTHER, unmatched, 4xx) bucket with one custom request, then capture series count.
	warmReq, _ := http.NewRequest("XWARM", ts.URL+"/unknown-warm", nil)
	resp, err = c.Do(warmReq)
	if err != nil {
		t.Fatalf("warm custom method: %v", err)
	}
	_ = resp.Body.Close()

	fetchMetrics := func() (string, httpapi.MetricsSnapshot) {
		rProm, err := c.Get(ts.URL + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer rProm.Body.Close()
		if ct := rProm.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
			t.Fatalf("unexpected /metrics Content-Type: %q", ct)
		}
		rawProm, _ := io.ReadAll(rProm.Body)

		rJSON, err := c.Get(ts.URL + "/v1/metrics")
		if err != nil {
			t.Fatalf("GET /v1/metrics: %v", err)
		}
		defer rJSON.Body.Close()
		var snap httpapi.MetricsSnapshot
		if err := json.NewDecoder(rJSON.Body).Decode(&snap); err != nil {
			t.Fatalf("decode /v1/metrics: %v", err)
		}
		return string(rawProm), snap
	}

	// Capture baseline series count (also warms /metrics and /v1/metrics themselves).
	_, _ = fetchMetrics()
	promBefore, snapBefore := fetchMetrics()
	seriesBefore := parsePrometheusSeries(t, promBefore)
	countSeriesBefore := len(seriesBefore)
	httpTotalBefore := snapBefore.HTTPDurationSeconds.Count

	// Bounded-cardinality stress test: 100 distinct custom HTTP method tokens (including a 4,001-byte
	// custom method token) + 100 random paths.
	longMethod := "M" + strings.Repeat("Z", 4000)
	for i := 0; i < 100; i++ {
		meth := fmt.Sprintf("CUSTOMMETH%03d", i)
		if i == 0 {
			meth = longMethod
		}
		req, err := http.NewRequest(meth, fmt.Sprintf("%s/rand-path-%03d/%d", ts.URL, i, i*31), nil)
		if err != nil {
			t.Fatalf("NewRequest(%d): %v", i, err)
		}
		res, err := c.Do(req)
		if err != nil {
			t.Fatalf("Do custom method %d: %v", i, err)
		}
		_ = res.Body.Close()
	}

	promAfter, snapAfter := fetchMetrics()
	seriesAfter := parsePrometheusSeries(t, promAfter)

	// Series count must NOT increase after 100 custom methods & 100 random paths!
	if len(seriesAfter) != countSeriesBefore {
		t.Fatalf("Prometheus series count grew from %d to %d under custom method/path stress", countSeriesBefore, len(seriesAfter))
	}
	if strings.Contains(promAfter, "CUSTOMMETH") || strings.Contains(promAfter, "ZZZZZ") || strings.Contains(promAfter, "rand-path") {
		t.Fatalf("unbounded custom method or raw path leaked into /metrics output")
	}
	otherUnmatchedKey := `ledgerd_http_requests_total{method="OTHER",route="unmatched",status_class="4xx"}`
	if got := seriesAfter[otherUnmatchedKey]; got != 101 {
		t.Fatalf("expected %s == 101 (1 warm + 100 stress), got %v", otherUnmatchedKey, got)
	}

	// Verify monotonic histogram buckets and exact _count == +Inf == JSON count.
	bounds := []string{"0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "+Inf"}
	var prevBucket float64
	for _, b := range bounds {
		k := fmt.Sprintf(`ledgerd_http_request_duration_seconds_bucket{le="%s"}`, b)
		v, ok := seriesAfter[k]
		if !ok {
			t.Fatalf("missing histogram bucket %s", k)
		}
		if v < prevBucket {
			t.Fatalf("histogram bucket %s (%v) < previous (%v)", b, v, prevBucket)
		}
		prevBucket = v
	}
	if seriesAfter["ledgerd_http_request_duration_seconds_count"] != prevBucket {
		t.Fatalf("_count=%v != +Inf=%v", seriesAfter["ledgerd_http_request_duration_seconds_count"], prevBucket)
	}
	// Note: snapAfter was fetched 1 request after promAfter (/metrics), so snapAfter.Count == promAfter.Count + 1.
	if uint64(seriesAfter["ledgerd_http_request_duration_seconds_count"])+1 != snapAfter.HTTPDurationSeconds.Count {
		t.Fatalf("JSON count=%d != Prometheus count+1 (%d)", snapAfter.HTTPDurationSeconds.Count, uint64(seriesAfter["ledgerd_http_request_duration_seconds_count"])+1)
	}
	if snapAfter.HTTPDurationSeconds.Count <= httpTotalBefore {
		t.Fatalf("expected HTTPDurationSeconds.Count to advance")
	}

	// Guard isolation check: non-loopback Host and cross-origin Origin return 403, increment ONLY
	// ledgerd_guard_rejections_total{reason}, and do NOT increment ledgerd_http_requests_total!
	_, snapPreGuard := fetchMetrics()
	var sumPreGuard uint64
	for _, r := range snapPreGuard.HTTPRequestsTotal {
		sumPreGuard += r.Count
	}

	badHostReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	badHostReq.Host = "attacker.example"
	resHost, err := c.Do(badHostReq)
	if err != nil || resHost.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on bad Host, got res=%v err=%v", resHost, err)
	}
	_ = resHost.Body.Close()

	badOrigReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/transfers", bytes.NewBufferString(`{}`))
	badOrigReq.Header.Set("Content-Type", "application/json")
	badOrigReq.Header.Set("Origin", "https://evil.example")
	resOrig, err := c.Do(badOrigReq)
	if err != nil || resOrig.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on bad Origin, got res=%v err=%v", resOrig, err)
	}
	_ = resOrig.Body.Close()

	badCrossReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	badCrossReq.Header.Set("Sec-Fetch-Site", "cross-site")
	resCross, err := c.Do(badCrossReq)
	if err != nil || resCross.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-site Sec-Fetch-Site, got res=%v err=%v", resCross, err)
	}
	_ = resCross.Body.Close()

	// Fetch /v1/metrics directly once (adds 1 for the previous /v1/metrics request itself, 0 for the three 403s!).
	rJSON, err := c.Get(ts.URL + "/v1/metrics")
	if err != nil {
		t.Fatalf("GET /v1/metrics post-guard: %v", err)
	}
	var snapPostGuard httpapi.MetricsSnapshot
	_ = json.NewDecoder(rJSON.Body).Decode(&snapPostGuard)
	_ = rJSON.Body.Close()

	var sumPostGuard uint64
	for _, r := range snapPostGuard.HTTPRequestsTotal {
		sumPostGuard += r.Count
	}
	// Exactly +1 from the snapPreGuard /v1/metrics call completing after snapPreGuard was rendered,
	// and ZERO from the 3 rejected guard requests!
	if sumPostGuard != sumPreGuard+1 {
		t.Fatalf("guard rejections leaked into ledgerd_http_requests_total: pre=%d post=%d (want %d)", sumPreGuard, sumPostGuard, sumPreGuard+1)
	}
	if snapPostGuard.GuardRejectionsTotal["forbidden_host"] != 1 ||
		snapPostGuard.GuardRejectionsTotal["forbidden_origin"] != 1 ||
		snapPostGuard.GuardRejectionsTotal["cross_site"] != 1 {
		t.Fatalf("unexpected guard rejection counts: %+v", snapPostGuard.GuardRejectionsTotal)
	}
}
