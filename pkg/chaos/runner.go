package chaos

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"time"
)

type Config struct {
	Driver        string
	DSN           string
	TenantID      string
	Txns          int
	Workers       int
	SigkillCycles int
	Wallets       int
}

type WindowSample struct {
	Window          int   `json:"window"`
	CompletedOps    int64 `json:"completed_ops"`
	DurationMs      int64 `json:"duration_ms"`
	OpsPerSec       int64 `json:"ops_per_sec"`
	P50LatencyUs    int64 `json:"p50_latency_us"`
	P95LatencyUs    int64 `json:"p95_latency_us"`
	SigkillsInWin   int   `json:"sigkills_in_window"`
	ReplaysInWindow int64 `json:"replays_in_window"`
}

type Report struct {
	Driver                 string         `json:"driver"`
	TenantID               string         `json:"tenant_id"`
	TotalOperations        int            `json:"total_operations"`
	Workers                int            `json:"workers"`
	Wallets                int            `json:"wallets"`
	ElapsedMs              int64          `json:"elapsed_ms"`
	ThroughputOpsPerSec    int64          `json:"throughput_ops_per_sec"`
	P50LatencyUs           int64          `json:"p50_latency_us"`
	P95LatencyUs           int64          `json:"p95_latency_us"`
	P99LatencyUs           int64          `json:"p99_latency_us"`
	SigkillCycles          int            `json:"sigkill_cycles"`
	RecoveryMedianMs       int64          `json:"recovery_median_ms"`
	RecoveryMaxMs          int64          `json:"recovery_max_ms"`
	TransfersPosted        int64          `json:"transfers_posted"`
	PartialCaptures        int64          `json:"partial_captures"`
	HoldsVoided            int64          `json:"holds_voided"`
	ExpiredHoldsSwept      int            `json:"expired_holds_swept"`
	OverdraftRejections    int64          `json:"overdraft_rejections"`
	IdempotentReplays      int64          `json:"idempotent_replays"`
	ScheduledReplays       int64          `json:"scheduled_replays"`
	CrashRecoveryReplays   int64          `json:"crash_recovery_replays"`
	NetworkRetries         int64          `json:"network_retries"`
	OverdraftsLeaked       int            `json:"overdrafts_leaked"`
	DuplicatePostings      int            `json:"duplicate_postings"`
	BrokenHashes           int            `json:"broken_hashes"`
	LeakedPendingMinor     int64          `json:"leaked_pending_minor"`
	ConservationDriftMinor int64          `json:"conservation_drift_minor"`
	HeadSeq                uint64         `json:"head_seq"`
	HeadHash               string         `json:"head_hash"`
	Verified               bool           `json:"verified"`
	Windows                []WindowSample `json:"windows"`
}

func percentileInt64(sorted []int64, num, den int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := (len(sorted)*num + den - 1) / den
	if idx <= 0 {
		return sorted[0]
	}
	if idx >= len(sorted) {
		return sorted[len(sorted)-1]
	}
	return sorted[idx-1]
}

func Run(ctx context.Context, cfg Config) (Report, error) {
	if cfg.Driver == "" {
		cfg.Driver = "sqlite"
	}
	if cfg.TenantID == "" {
		cfg.TenantID = fmt.Sprintf("chaos_%d", time.Now().UTC().UnixNano())
	}
	if cfg.Txns <= 0 {
		cfg.Txns = 100_000
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 32
	}
	if cfg.Wallets < 4 {
		cfg.Wallets = 64
	}

	workDir, err := os.MkdirTemp("", "ledger-chaos-*")
	if err != nil {
		return Report{}, err
	}
	defer os.RemoveAll(workDir)

	if cfg.Driver == "sqlite" && cfg.DSN == "" {
		cfg.DSN = workDir + "/chaos.db"
	}

	binPath, err := buildLedgerdBinary(ctx, workDir)
	if err != nil {
		return Report{}, err
	}

	sup := newDaemonSupervisor(binPath, cfg.Driver, cfg.DSN, workDir)
	if err := sup.Start(ctx); err != nil {
		return Report{}, err
	}
	defer sup.Stop()

	tr := &http.Transport{
		MaxIdleConns:        cfg.Workers * 2,
		MaxIdleConnsPerHost: cfg.Workers * 2,
		MaxConnsPerHost:     cfg.Workers * 2,
		IdleConnTimeout:     60 * time.Second,
		DisableCompression:  true,
	}
	defer tr.CloseIdleConnections()

	cs := &chaosState{
		sup:          sup,
		client:       &http.Client{Transport: tr, Timeout: 5 * time.Second},
		tenant:       cfg.TenantID,
		wallets:      cfg.Wallets,
		walletDeltas: make([]atomic.Int64, cfg.Wallets),
	}
	if err := cs.seedAccounts(ctx); err != nil {
		return Report{}, err
	}

	return executeWindowedChaos(ctx, cfg, cs, sup)
}
