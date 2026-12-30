package chaos_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
)

func buildSyntheticReport(t *testing.T, windowSamples [][]int64) chaos.Report {
	t.Helper()
	var all []int64
	sortedWins := make([][]int64, len(windowSamples))
	for i, raw := range windowSamples {
		cp := append([]int64(nil), raw...)
		slices.Sort(cp)
		sortedWins[i] = cp
		all = append(all, cp...)
	}
	slices.Sort(all)

	pct := func(sorted []int64, num, den int) int64 {
		idx := (len(sorted)*num + den - 1) / den
		if idx <= 0 {
			return sorted[0]
		}
		if idx >= len(sorted) {
			return sorted[len(sorted)-1]
		}
		return sorted[idx-1]
	}
	mean := func(vals []int64) int64 {
		n := int64(len(vals))
		var q, r int64
		for _, v := range vals {
			q += v / n
			r += v % n
			if r >= n {
				q++
				r -= n
			}
		}
		if r*2 >= n {
			q++
		}
		return q
	}

	headlineP50 := pct(all, 50, 100)
	windows := make([]chaos.WindowSample, len(sortedWins))
	winP50s := make([]int64, len(sortedWins))
	var completed int64
	for i, ws := range sortedWins {
		completed += int64(len(ws))
		p50 := pct(ws, 50, 100)
		winP50s[i] = p50
		windows[i] = chaos.WindowSample{
			Window:             i + 1,
			OpCount:            len(ws),
			CompletedOps:       completed,
			DurationMs:         1000,
			OpsPerSec:          int64(len(ws)),
			MinLatencyUs:       ws[0],
			P25LatencyUs:       pct(ws, 25, 100),
			P50LatencyUs:       p50,
			P75LatencyUs:       pct(ws, 75, 100),
			P95LatencyUs:       pct(ws, 95, 100),
			P99LatencyUs:       pct(ws, 99, 100),
			MaxLatencyUs:       ws[len(ws)-1],
			MeanLatencyUs:      mean(ws),
			CountLTHeadlineP50: sort.Search(len(ws), func(j int) bool { return ws[j] >= headlineP50 }),
			CountLEHeadlineP50: sort.Search(len(ws), func(j int) bool { return ws[j] > headlineP50 }),
			SigkillsInWin:      1,
			ReplaysInWindow:    2,
		}
	}
	slices.Sort(winP50s)

	totalOps := len(all)
	return chaos.Report{
		Driver:   "sqlite",
		TenantID: "t_synth",
		Provenance: chaos.Provenance{
			CodeGitSHA:    "0123456789abcdef0123456789abcdef01234567",
			GitDirty:      false,
			GoVersion:     "go1.24.13",
			GOOS:          "linux",
			GOARCH:        "amd64",
			CGOEnabled:    false,
			CPUCount:      8,
			DriverModule:  "modernc.org/sqlite@v1.37.0",
			EngineVersion: "3.49.1",
			RecordedAtUTC: "2026-12-29T00:00:00Z",
		},
		TotalOperations:      totalOps,
		Workers:              32,
		Wallets:              64,
		ElapsedMs:            int64(len(sortedWins) * 1000),
		ThroughputOpsPerSec:  int64(totalOps) / int64(len(sortedWins)),
		MeanLatencyUs:        mean(all),
		WindowP50MedianUs:    pct(winP50s, 50, 100),
		P50LatencyUs:         headlineP50,
		P95LatencyUs:         pct(all, 95, 100),
		P99LatencyUs:         pct(all, 99, 100),
		SigkillCycles:        len(sortedWins),
		RecoveryMedianMs:     10,
		RecoveryMaxMs:        20,
		TransfersPosted:      int64(totalOps),
		IdempotentReplays:    int64(len(sortedWins) * 2),
		ScheduledReplays:     int64(len(sortedWins) * 2),
		CrashRecoveryReplays: 0,
		HeadSeq:              uint64(1 + totalOps),
		HeadHash:             "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Verified:             true,
		Windows:              windows,
	}
}

func TestValidateReportReconciliationAcceptsBimodalAndUnimodal(t *testing.T) {
	// 1. Unimodal 20-window distribution.
	unimodal := make([][]int64, 20)
	for w := 0; w < 20; w++ {
		vals := make([]int64, 200)
		for i := range vals {
			vals[i] = int64(1000 + w*50 + i*20)
		}
		unimodal[w] = vals
	}
	uniRep := buildSyntheticReport(t, unimodal)
	if err := chaos.ValidateReportReconciliation(uniRep); err != nil {
		t.Fatalf("unimodal report unexpectedly failed reconciliation: %v", err)
	}
	if err := chaos.ValidateCommittedProvenance(uniRep); err != nil {
		t.Fatalf("unimodal report unexpectedly failed provenance: %v", err)
	}

	// 2. Strongly bimodal 20-window distribution where 18/20 windows have p50 > headline p50.
	bimodal := make([][]int64, 20)
	for w := 0; w < 20; w++ {
		vals := make([]int64, 200)
		if w < 2 {
			// Early windows: 95% fast mode (<= 6,500 us), 5% slow mode.
			for i := range vals {
				if i < 190 {
					vals[i] = int64(2000 + i*20)
				} else {
					vals[i] = int64(10000 + (i-190)*300)
				}
			}
		} else {
			// Later 18 windows: 47% fast mode (<= 7,000 us), 53% slow mode (>= 9,500 us),
			// so every window's p50 >= 9,500 us while pooled headline p50 stays <= 7,000 us.
			for i := range vals {
				if i < 94 {
					vals[i] = int64(2500 + i*45)
				} else {
					vals[i] = int64(9500 + (i-94)*70)
				}
			}
		}
		bimodal[w] = vals
	}
	biRep := buildSyntheticReport(t, bimodal)
	aboveCount := 0
	for _, w := range biRep.Windows {
		if w.P50LatencyUs > biRep.P50LatencyUs {
			aboveCount++
		}
	}
	if aboveCount != 18 {
		t.Fatalf("expected synthetic bimodal test to have 18/20 windows above headline p50, got %d (headline=%d)",
			aboveCount, biRep.P50LatencyUs)
	}
	if err := chaos.ValidateReportReconciliation(biRep); err != nil {
		t.Fatalf("bimodal report unexpectedly failed reconciliation: %v", err)
	}

	// 3. Single-window uneven-count edge case (numWindows == 1) and uneven trailing window.
	singleRep := buildSyntheticReport(t, [][]int64{{50, 100, 150, 200, 250, 300, 350}})
	if err := chaos.ValidateReportReconciliation(singleRep); err != nil {
		t.Fatalf("single-window report unexpectedly failed reconciliation: %v", err)
	}
	unevenRep := buildSyntheticReport(t, [][]int64{
		{10, 20, 30},
		{15, 25, 35, 45, 55},
	})
	if err := chaos.ValidateReportReconciliation(unevenRep); err != nil {
		t.Fatalf("uneven-window report unexpectedly failed reconciliation: %v", err)
	}
}

func TestValidateReportReconciliationRejectsDrift(t *testing.T) {
	base := make([][]int64, 4)
	for w := 0; w < 4; w++ {
		vals := make([]int64, 100)
		for i := range vals {
			vals[i] = int64(500 + w*100 + i*10)
		}
		base[w] = vals
	}

	t.Run("corrupted_headline_p50_below_window_min", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.P50LatencyUs = 100
		if err := chaos.ValidateReportReconciliation(rep); err == nil {
			t.Fatalf("expected error for headline p50 below all window p50s")
		}
	})

	t.Run("violated_count_le_rank50", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.Windows[0].CountLEHeadlineP50 = 0
		rep.Windows[0].CountLTHeadlineP50 = 0
		if err := chaos.ValidateReportReconciliation(rep); err == nil {
			t.Fatalf("expected error when sum(count_le_headline_p50) < rank50 or outside ladder bounds")
		}
	})

	t.Run("violated_weighted_mean", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.MeanLatencyUs += 25
		if err := chaos.ValidateReportReconciliation(rep); err == nil {
			t.Fatalf("expected error when headline mean diverges from weighted window mean")
		}
	})

	t.Run("violated_head_seq_counter", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.HeadSeq += 1
		if err := chaos.ValidateReportReconciliation(rep); err == nil {
			t.Fatalf("expected error when head_seq disagrees with entry counters")
		}
	})

	t.Run("violated_window_p50_median", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.WindowP50MedianUs += 10
		if err := chaos.ValidateReportReconciliation(rep); err == nil {
			t.Fatalf("expected error when window_p50_median_us disagrees with window p50 median")
		}
	})

	t.Run("invalid_provenance_dirty_and_short_sha", func(t *testing.T) {
		rep := buildSyntheticReport(t, base)
		rep.Provenance.GitDirty = true
		if err := chaos.ValidateCommittedProvenance(rep); err == nil {
			t.Fatalf("expected error when provenance.git_dirty is true")
		}

		rep2 := buildSyntheticReport(t, base)
		rep2.Provenance.CodeGitSHA = "deadbeef"
		if err := chaos.ValidateCommittedProvenance(rep2); err == nil {
			t.Fatalf("expected error when provenance.code_git_sha is not 40 lowercase hex chars")
		}

		rep3 := buildSyntheticReport(t, base)
		rep3.Provenance.EngineVersion = ""
		if err := chaos.ValidateCommittedProvenance(rep3); err == nil {
			t.Fatalf("expected error when provenance.engine_version is empty")
		}
	})
}

func findChaosRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above %s", dir)
		}
		dir = parent
	}
}

func TestCommittedBenchmarksReconcileAndProvenance(t *testing.T) {
	root := findChaosRepoRoot(t)
	cases := []struct {
		file   string
		driver string
	}{
		{file: filepath.Join("benchmarks", "sqlite-100k-sigkill.json"), driver: "sqlite"},
		{file: filepath.Join("benchmarks", "postgres-100k-sigkill.json"), driver: "postgres"},
	}

	for _, tc := range cases {
		t.Run(tc.driver, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(root, tc.file))
			if err != nil {
				t.Fatalf("read %s: %v", tc.file, err)
			}
			var rep chaos.Report
			if err := json.Unmarshal(raw, &rep); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.file, err)
			}
			if rep.Driver != tc.driver {
				t.Errorf("%s: driver=%q, want %q", tc.file, rep.Driver, tc.driver)
			}
			if !rep.Verified {
				t.Errorf("%s: verified must be true", tc.file)
			}
			if rep.TotalOperations != 100_000 {
				t.Errorf("%s: total_operations=%d, want 100000", tc.file, rep.TotalOperations)
			}
			if rep.OverdraftsLeaked != 0 {
				t.Errorf("%s: overdrafts_leaked=%d, want 0", tc.file, rep.OverdraftsLeaked)
			}
			if rep.DuplicatePostings != 0 {
				t.Errorf("%s: duplicate_postings=%d, want 0", tc.file, rep.DuplicatePostings)
			}
			if rep.BrokenHashes != 0 {
				t.Errorf("%s: broken_hashes=%d, want 0", tc.file, rep.BrokenHashes)
			}
			if rep.LeakedPendingMinor != 0 {
				t.Errorf("%s: leaked_pending_minor=%d, want 0", tc.file, rep.LeakedPendingMinor)
			}
			if rep.ConservationDriftMinor != 0 {
				t.Errorf("%s: conservation_drift_minor=%d, want 0", tc.file, rep.ConservationDriftMinor)
			}
			if err := chaos.ValidateReportReconciliation(rep); err != nil {
				t.Errorf("%s: ValidateReportReconciliation failed: %v", tc.file, err)
			}
			if err := chaos.ValidateCommittedProvenance(rep); err != nil {
				t.Errorf("%s: ValidateCommittedProvenance failed: %v", tc.file, err)
			}
		})
	}
}
