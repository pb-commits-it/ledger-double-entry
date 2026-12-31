package httpapi

import (
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const ServerVersion = "0.2.0"

// RouteSpec describes a single registered HTTP route and its Idempotency-Key contract.
type RouteSpec struct {
	Method                 string `json:"method"`
	Path                   string `json:"path"`
	RequiresIdempotencyKey bool   `json:"requires_idempotency_key"`
}

const (
	numMethods      = 8
	numStatusClass  = 5
	numRoutes       = 21 // 20 registered routes + "unmatched"
	numOperations   = 17
	numOutcomes     = 7
	numGuardReasons = 6
	numDurBuckets   = 11
)

var (
	methodLabels = [numMethods]string{
		"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "OTHER",
	}
	statusClassLabels = [numStatusClass]string{
		"2xx", "3xx", "4xx", "5xx", "other",
	}
	routeLabels = [numRoutes]string{
		"/healthz",
		"/metrics",
		"/v1/metrics",
		"/v1/accounts",
		"/v1/accounts/{id}/balances",
		"/v1/transfers",
		"/v1/holds",
		"/v1/holds/{id}/capture",
		"/v1/holds/{id}/void",
		"/v1/holds/sweep",
		"/v1/fx/convert",
		"/v1/batches",
		"/v1/scheduled",
		"/v1/scheduled/materialize",
		"/v1/scheduled/{id}/cancel",
		"/v1/audit/verify",
		"/v1/audit/trial-balance",
		"/v1/audit/proof",
		"/v1/outbox",
		"/v1/outbox/ack",
		"unmatched",
	}
	operationLabels = [numOperations]string{
		"create_account",
		"get_balance",
		"post_transfer",
		"place_hold",
		"capture_hold",
		"void_hold",
		"sweep_holds",
		"convert_fx",
		"post_batch",
		"schedule_entry",
		"materialize_scheduled",
		"cancel_scheduled",
		"verify_integrity",
		"trial_balance",
		"export_proof",
		"read_outbox",
		"ack_outbox",
	}
	outcomeLabels = [numOutcomes]string{
		"committed", "replayed", "conflict", "unprocessable", "bad_request", "not_found", "error",
	}
	guardReasonLabels = [numGuardReasons]string{
		"forbidden_host",
		"forbidden_origin",
		"cross_site",
		"unsupported_media_type",
		"payload_too_large",
		"missing_idempotency_key",
	}
	durationBucketBoundsSec = [numDurBuckets]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
	}
	durationBucketBoundsNs = [numDurBuckets]int64{
		1_000_000,
		5_000_000,
		10_000_000,
		25_000_000,
		50_000_000,
		100_000_000,
		250_000_000,
		500_000_000,
		1_000_000_000,
		2_500_000_000,
		5_000_000_000,
	}
)

const (
	opCreateAccount = iota
	opGetBalance
	opPostTransfer
	opPlaceHold
	opCaptureHold
	opVoidHold
	opSweepHolds
	opConvertFX
	opPostBatch
	opScheduleEntry
	opMaterializeScheduled
	opCancelScheduled
	opVerifyIntegrity
	opTrialBalance
	opExportProof
	opReadOutbox
	opAckOutbox
)

const (
	outcomeCommitted = iota
	outcomeReplayed
	outcomeConflict
	outcomeUnprocessable
	outcomeBadRequest
	outcomeNotFound
	outcomeError
)

const (
	guardForbiddenHost = iota
	guardForbiddenOrigin
	guardCrossSite
	guardUnsupportedMediaType
	guardPayloadTooLarge
	guardMissingIdempotencyKey
)

const routeIdxUnmatched = numRoutes - 1

func normalizeMetricMethod(m string) int {
	switch m {
	case http.MethodGet:
		return 0
	case http.MethodHead:
		return 1
	case http.MethodPost:
		return 2
	case http.MethodPut:
		return 3
	case http.MethodPatch:
		return 4
	case http.MethodDelete:
		return 5
	case http.MethodOptions:
		return 6
	default:
		return 7 // OTHER
	}
}

func normalizeStatusClass(status int) int {
	switch {
	case status >= 200 && status < 300:
		return 0
	case status >= 300 && status < 400:
		return 1
	case status >= 400 && status < 500:
		return 2
	case status >= 500 && status < 600:
		return 3
	default:
		return 4
	}
}

func routeIndexForPattern(pattern string) int {
	if pattern == "" {
		return routeIdxUnmatched
	}
	path := pattern
	if sp := strings.IndexByte(pattern, ' '); sp >= 0 {
		path = pattern[sp+1:]
	}
	for i := 0; i < routeIdxUnmatched; i++ {
		if routeLabels[i] == path {
			return i
		}
	}
	return routeIdxUnmatched
}

// MetricsRegistry provides lock-free, compile-time-bounded HTTP and domain operation metrics
// rendered in Prometheus 0.0.4 text exposition and structured JSON.
type MetricsRegistry struct {
	startedAt      time.Time
	inFlight       atomic.Int64
	httpReqs       [numMethods][numRoutes][numStatusClass]atomic.Uint64
	durBuckets     [numDurBuckets + 1]atomic.Uint64 // last slot is +Inf (total count)
	durSumNs       atomic.Uint64
	operations     [numOperations][numOutcomes]atomic.Uint64
	guardRejection [numGuardReasons]atomic.Uint64
}

func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{startedAt: time.Now().UTC()}
}

func (m *MetricsRegistry) IncGuardRejection(reasonIdx int) {
	if m == nil || reasonIdx < 0 || reasonIdx >= numGuardReasons {
		return
	}
	m.guardRejection[reasonIdx].Add(1)
}

func (m *MetricsRegistry) IncOperation(opIdx, outcomeIdx int) {
	if m == nil || opIdx < 0 || opIdx >= numOperations || outcomeIdx < 0 || outcomeIdx >= numOutcomes {
		return
	}
	m.operations[opIdx][outcomeIdx].Add(1)
}

func (m *MetricsRegistry) ObserveHTTP(method, pattern string, status int, dur time.Duration) {
	if m == nil {
		return
	}
	mi := normalizeMetricMethod(method)
	ri := routeIndexForPattern(pattern)
	si := normalizeStatusClass(status)
	m.httpReqs[mi][ri][si].Add(1)

	ns := dur.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	m.durSumNs.Add(uint64(ns))
	for i, bound := range durationBucketBoundsNs {
		if ns <= bound {
			m.durBuckets[i].Add(1)
		}
	}
	m.durBuckets[numDurBuckets].Add(1)
}

func statusToOutcome(status int, replayed bool) int {
	if replayed {
		return outcomeReplayed
	}
	switch {
	case status >= 200 && status < 300:
		return outcomeCommitted
	case status == http.StatusConflict:
		return outcomeConflict
	case status == http.StatusUnprocessableEntity:
		return outcomeUnprocessable
	case status == http.StatusBadRequest || status == http.StatusUnsupportedMediaType || status == http.StatusRequestEntityTooLarge:
		return outcomeBadRequest
	case status == http.StatusNotFound:
		return outcomeNotFound
	default:
		return outcomeError
	}
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// MetricsSnapshot is the structured JSON payload served by GET /v1/metrics.
type MetricsSnapshot struct {
	Version              string            `json:"version"`
	GoVersion            string            `json:"go_version"`
	UptimeSeconds        float64           `json:"uptime_seconds"`
	HTTPRequestsInFlight int64             `json:"http_requests_in_flight"`
	HTTPRequestsTotal    []HTTPMetricRow   `json:"http_requests_total"`
	HTTPDurationSeconds  DurationHistogram `json:"http_request_duration_seconds"`
	OperationsTotal      []OpMetricRow     `json:"operations_total"`
	GuardRejectionsTotal map[string]uint64 `json:"guard_rejections_total"`
}

type HTTPMetricRow struct {
	Method      string `json:"method"`
	Route       string `json:"route"`
	StatusClass string `json:"status_class"`
	Count       uint64 `json:"count"`
}

type DurationHistogram struct {
	Buckets map[string]uint64 `json:"buckets"`
	Count   uint64            `json:"count"`
	Sum     float64           `json:"sum"`
}

type OpMetricRow struct {
	Operation string `json:"operation"`
	Outcome   string `json:"outcome"`
	Count     uint64 `json:"count"`
}

func (m *MetricsRegistry) Snapshot() MetricsSnapshot {
	snap := MetricsSnapshot{
		Version:              ServerVersion,
		GoVersion:            runtime.Version(),
		UptimeSeconds:        time.Since(m.startedAt).Seconds(),
		HTTPRequestsInFlight: m.inFlight.Load(),
		HTTPRequestsTotal:    make([]HTTPMetricRow, 0),
		OperationsTotal:      make([]OpMetricRow, 0),
		GuardRejectionsTotal: make(map[string]uint64, numGuardReasons),
	}

	for mi := 0; mi < numMethods; mi++ {
		for ri := 0; ri < numRoutes; ri++ {
			for si := 0; si < numStatusClass; si++ {
				c := m.httpReqs[mi][ri][si].Load()
				if c > 0 {
					snap.HTTPRequestsTotal = append(snap.HTTPRequestsTotal, HTTPMetricRow{
						Method:      methodLabels[mi],
						Route:       routeLabels[ri],
						StatusClass: statusClassLabels[si],
						Count:       c,
					})
				}
			}
		}
	}

	// Capture cumulative histogram counts in strictly monotonic order.
	buckets := make(map[string]uint64, numDurBuckets+1)
	var prev uint64
	for i, bound := range durationBucketBoundsSec {
		c := m.durBuckets[i].Load()
		if c < prev {
			c = prev
		}
		prev = c
		buckets[strconv.FormatFloat(bound, 'f', -1, 64)] = c
	}
	totalCount := m.durBuckets[numDurBuckets].Load()
	if totalCount < prev {
		totalCount = prev
	}
	buckets["+Inf"] = totalCount
	snap.HTTPDurationSeconds = DurationHistogram{
		Buckets: buckets,
		Count:   totalCount,
		Sum:     float64(m.durSumNs.Load()) / 1e9,
	}

	for oi := 0; oi < numOperations; oi++ {
		for ui := 0; ui < numOutcomes; ui++ {
			c := m.operations[oi][ui].Load()
			if c > 0 {
				snap.OperationsTotal = append(snap.OperationsTotal, OpMetricRow{
					Operation: operationLabels[oi],
					Outcome:   outcomeLabels[ui],
					Count:     c,
				})
			}
		}
	}
	for ri := 0; ri < numGuardReasons; ri++ {
		snap.GuardRejectionsTotal[guardReasonLabels[ri]] = m.guardRejection[ri].Load()
	}
	return snap
}

// RenderPrometheus renders all metrics in Prometheus 0.0.4 text exposition format.
func (m *MetricsRegistry) RenderPrometheus() string {
	snap := m.Snapshot()
	var b strings.Builder

	b.WriteString("# HELP ledgerd_build_info Build metadata for ledgerd.\n")
	b.WriteString("# TYPE ledgerd_build_info gauge\n")
	fmt.Fprintf(&b, "ledgerd_build_info{version=%q,go_version=%q} 1\n", snap.Version, snap.GoVersion)

	b.WriteString("# HELP ledgerd_uptime_seconds Process uptime in seconds.\n")
	b.WriteString("# TYPE ledgerd_uptime_seconds gauge\n")
	fmt.Fprintf(&b, "ledgerd_uptime_seconds %.6f\n", snap.UptimeSeconds)

	b.WriteString("# HELP ledgerd_http_requests_in_flight Currently executing HTTP requests.\n")
	b.WriteString("# TYPE ledgerd_http_requests_in_flight gauge\n")
	fmt.Fprintf(&b, "ledgerd_http_requests_in_flight %d\n", snap.HTTPRequestsInFlight)

	b.WriteString("# HELP ledgerd_http_requests_total Total guarded HTTP requests by closed-enum method, static route, and status class.\n")
	b.WriteString("# TYPE ledgerd_http_requests_total counter\n")
	for _, row := range snap.HTTPRequestsTotal {
		fmt.Fprintf(&b, "ledgerd_http_requests_total{method=%q,route=%q,status_class=%q} %d\n",
			row.Method, row.Route, row.StatusClass, row.Count)
	}

	b.WriteString("# HELP ledgerd_http_request_duration_seconds Guarded HTTP request duration histogram in seconds.\n")
	b.WriteString("# TYPE ledgerd_http_request_duration_seconds histogram\n")
	for _, bound := range durationBucketBoundsSec {
		key := strconv.FormatFloat(bound, 'f', -1, 64)
		fmt.Fprintf(&b, "ledgerd_http_request_duration_seconds_bucket{le=%q} %d\n", key, snap.HTTPDurationSeconds.Buckets[key])
	}
	fmt.Fprintf(&b, "ledgerd_http_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", snap.HTTPDurationSeconds.Buckets["+Inf"])
	fmt.Fprintf(&b, "ledgerd_http_request_duration_seconds_sum %.9f\n", snap.HTTPDurationSeconds.Sum)
	fmt.Fprintf(&b, "ledgerd_http_request_duration_seconds_count %d\n", snap.HTTPDurationSeconds.Count)

	b.WriteString("# HELP ledgerd_operations_total Domain ledger operations by closed-enum operation and outcome.\n")
	b.WriteString("# TYPE ledgerd_operations_total counter\n")
	for _, row := range snap.OperationsTotal {
		fmt.Fprintf(&b, "ledgerd_operations_total{operation=%q,outcome=%q} %d\n", row.Operation, row.Outcome, row.Count)
	}

	b.WriteString("# HELP ledgerd_guard_rejections_total Requests rejected by HTTP loopback, CSRF, media-type, size, or idempotency guards.\n")
	b.WriteString("# TYPE ledgerd_guard_rejections_total counter\n")
	for _, reason := range guardReasonLabels {
		fmt.Fprintf(&b, "ledgerd_guard_rejections_total{reason=%q} %d\n", reason, snap.GuardRejectionsTotal[reason])
	}

	return b.String()
}
