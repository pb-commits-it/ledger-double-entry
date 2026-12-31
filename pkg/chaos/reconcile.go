package chaos

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

type ladderPoint struct {
	rank int
	val  int64
}

func windowLadder(w WindowSample) [7]ladderPoint {
	n := w.OpCount
	return [7]ladderPoint{
		{rank: 1, val: w.MinLatencyUs},
		{rank: (n*25 + 99) / 100, val: w.P25LatencyUs},
		{rank: (n*50 + 99) / 100, val: w.P50LatencyUs},
		{rank: (n*75 + 99) / 100, val: w.P75LatencyUs},
		{rank: (n*95 + 99) / 100, val: w.P95LatencyUs},
		{rank: (n*99 + 99) / 100, val: w.P99LatencyUs},
		{rank: n, val: w.MaxLatencyUs},
	}
}

func windowCountBounds(w WindowSample, threshold int64) (minLT, maxLT, minLE, maxLE int) {
	n := w.OpCount
	minLT, maxLT = 0, n
	minLE, maxLE = 0, n
	for _, pt := range windowLadder(w) {
		if pt.val < threshold && pt.rank > minLT {
			minLT = pt.rank
		}
		if pt.val >= threshold && pt.rank-1 < maxLT {
			maxLT = pt.rank - 1
		}
		if pt.val <= threshold && pt.rank > minLE {
			minLE = pt.rank
		}
		if pt.val > threshold && pt.rank-1 < maxLE {
			maxLE = pt.rank - 1
		}
	}
	return minLT, maxLT, minLE, maxLE
}

// ValidateReportReconciliation verifies counter sums, latency monotonicity, exact pooled-median
// rank bounds, order-statistic quartile feasibility bounds, and weighted-mean consistency.
func ValidateReportReconciliation(rep Report) error {
	if rep.TotalOperations <= 0 {
		return fmt.Errorf("total_operations must be positive, got %d", rep.TotalOperations)
	}
	if len(rep.Windows) == 0 {
		return fmt.Errorf("windows slice must not be empty")
	}
	if rep.P50LatencyUs <= 0 || rep.P50LatencyUs > rep.P95LatencyUs || rep.P95LatencyUs > rep.P99LatencyUs {
		return fmt.Errorf("invalid headline percentile order: p50=%d p95=%d p99=%d",
			rep.P50LatencyUs, rep.P95LatencyUs, rep.P99LatencyUs)
	}
	if rep.MeanLatencyUs <= 0 {
		return fmt.Errorf("mean_latency_us must be positive, got %d", rep.MeanLatencyUs)
	}

	var sumOps, sumKills int
	var sumReplays int64
	var sumLT50, sumLE50 int
	var minWinP50, maxWinP50 int64
	var minWinP95, maxWinP95 int64
	var minWinP99, maxWinP99 int64
	var qMinLT50, qMaxLE50 int
	var qMinLT95, qMaxLE95 int
	var qMinLT99, qMaxLE99 int

	totalN := int64(rep.TotalOperations)
	var weightedQ, weightedR int64
	winP50s := make([]int64, len(rep.Windows))

	for i, w := range rep.Windows {
		if w.Window != i+1 {
			return fmt.Errorf("window[%d]: expected window=%d, got %d", i, i+1, w.Window)
		}
		if w.OpCount <= 0 {
			return fmt.Errorf("window %d: op_count must be positive, got %d", w.Window, w.OpCount)
		}
		sumOps += w.OpCount
		if w.CompletedOps != int64(sumOps) {
			return fmt.Errorf("window %d: completed_ops=%d does not match cumulative op_count=%d", w.Window, w.CompletedOps, sumOps)
		}
		if w.SigkillsInWin < 0 {
			return fmt.Errorf("window %d: negative sigkills_in_window=%d", w.Window, w.SigkillsInWin)
		}
		if w.ReplaysInWindow < 0 {
			return fmt.Errorf("window %d: negative replays_in_window=%d", w.Window, w.ReplaysInWindow)
		}
		sumKills += w.SigkillsInWin
		sumReplays += w.ReplaysInWindow

		if !(0 < w.MinLatencyUs &&
			w.MinLatencyUs <= w.P25LatencyUs &&
			w.P25LatencyUs <= w.P50LatencyUs &&
			w.P50LatencyUs <= w.P75LatencyUs &&
			w.P75LatencyUs <= w.P95LatencyUs &&
			w.P95LatencyUs <= w.P99LatencyUs &&
			w.P99LatencyUs <= w.MaxLatencyUs) {
			return fmt.Errorf("window %d: non-monotonic latency ladder min=%d p25=%d p50=%d p75=%d p95=%d p99=%d max=%d",
				w.Window, w.MinLatencyUs, w.P25LatencyUs, w.P50LatencyUs, w.P75LatencyUs, w.P95LatencyUs, w.P99LatencyUs, w.MaxLatencyUs)
		}
		if w.MeanLatencyUs < w.MinLatencyUs || w.MeanLatencyUs > w.MaxLatencyUs {
			return fmt.Errorf("window %d: mean_latency_us=%d outside [min=%d, max=%d]",
				w.Window, w.MeanLatencyUs, w.MinLatencyUs, w.MaxLatencyUs)
		}
		if w.CountLTHeadlineP50 < 0 || w.CountLTHeadlineP50 > w.CountLEHeadlineP50 || w.CountLEHeadlineP50 > w.OpCount {
			return fmt.Errorf("window %d: invalid headline p50 counts lt=%d le=%d op_count=%d",
				w.Window, w.CountLTHeadlineP50, w.CountLEHeadlineP50, w.OpCount)
		}

		minLT50, maxLT50, minLE50, maxLE50 := windowCountBounds(w, rep.P50LatencyUs)
		if w.CountLTHeadlineP50 < minLT50 || w.CountLTHeadlineP50 > maxLT50 {
			return fmt.Errorf("window %d: count_lt_headline_p50=%d outside ladder bounds [%d, %d]",
				w.Window, w.CountLTHeadlineP50, minLT50, maxLT50)
		}
		if w.CountLEHeadlineP50 < minLE50 || w.CountLEHeadlineP50 > maxLE50 {
			return fmt.Errorf("window %d: count_le_headline_p50=%d outside ladder bounds [%d, %d]",
				w.Window, w.CountLEHeadlineP50, minLE50, maxLE50)
		}
		qMinLT50 += minLT50
		qMaxLE50 += maxLE50

		minLT95, _, _, maxLE95 := windowCountBounds(w, rep.P95LatencyUs)
		qMinLT95 += minLT95
		qMaxLE95 += maxLE95

		minLT99, _, _, maxLE99 := windowCountBounds(w, rep.P99LatencyUs)
		qMinLT99 += minLT99
		qMaxLE99 += maxLE99

		sumLT50 += w.CountLTHeadlineP50
		sumLE50 += w.CountLEHeadlineP50

		if i == 0 {
			minWinP50, maxWinP50 = w.P50LatencyUs, w.P50LatencyUs
			minWinP95, maxWinP95 = w.P95LatencyUs, w.P95LatencyUs
			minWinP99, maxWinP99 = w.P99LatencyUs, w.P99LatencyUs
		} else {
			minWinP50 = min(minWinP50, w.P50LatencyUs)
			maxWinP50 = max(maxWinP50, w.P50LatencyUs)
			minWinP95 = min(minWinP95, w.P95LatencyUs)
			maxWinP95 = max(maxWinP95, w.P95LatencyUs)
			minWinP99 = min(minWinP99, w.P99LatencyUs)
			maxWinP99 = max(maxWinP99, w.P99LatencyUs)
		}
		winP50s[i] = w.P50LatencyUs

		opN := int64(w.OpCount)
		qPart := (w.MeanLatencyUs / totalN) * opN
		rPart := (w.MeanLatencyUs % totalN) * opN
		weightedQ += qPart + rPart/totalN
		weightedR += rPart % totalN
		if weightedR >= totalN {
			weightedQ += weightedR / totalN
			weightedR = weightedR % totalN
		}
	}

	if sumOps != rep.TotalOperations {
		return fmt.Errorf("sum(window.op_count)=%d != total_operations=%d", sumOps, rep.TotalOperations)
	}
	if last := rep.Windows[len(rep.Windows)-1]; last.CompletedOps != int64(rep.TotalOperations) {
		return fmt.Errorf("final window completed_ops=%d != total_operations=%d", last.CompletedOps, rep.TotalOperations)
	}
	if sumKills != rep.SigkillCycles {
		return fmt.Errorf("sum(window.sigkills_in_window)=%d != sigkill_cycles=%d", sumKills, rep.SigkillCycles)
	}
	if sumReplays != rep.IdempotentReplays {
		return fmt.Errorf("sum(window.replays_in_window)=%d != idempotent_replays=%d", sumReplays, rep.IdempotentReplays)
	}
	if rep.ScheduledReplays+rep.CrashRecoveryReplays != rep.IdempotentReplays {
		return fmt.Errorf("scheduled_replays(%d) + crash_recovery_replays(%d) != idempotent_replays(%d)",
			rep.ScheduledReplays, rep.CrashRecoveryReplays, rep.IdempotentReplays)
	}
	if rep.TransfersPosted < 0 || rep.PartialCaptures < 0 || rep.HoldsVoided < 0 || rep.ExpiredHoldsSwept < 0 ||
		rep.SeedEntries < 0 || rep.FXConversionsPosted < 0 || rep.BatchesPosted < 0 || rep.BatchEntriesPosted < 0 {
		return fmt.Errorf("negative journal entry counters: seeds=%d transfers=%d captures=%d voids=%d swept=%d fx=%d batches=%d batch_entries=%d",
			rep.SeedEntries, rep.TransfersPosted, rep.PartialCaptures, rep.HoldsVoided, rep.ExpiredHoldsSwept,
			rep.FXConversionsPosted, rep.BatchesPosted, rep.BatchEntriesPosted)
	}
	baseSeeds := rep.SeedEntries
	if baseSeeds == 0 {
		baseSeeds = 1
	}
	wantHeadSeq := uint64(baseSeeds + rep.TransfersPosted + rep.PartialCaptures + rep.HoldsVoided + int64(rep.ExpiredHoldsSwept) + 2*rep.FXConversionsPosted + rep.BatchEntriesPosted)
	if rep.HeadSeq != wantHeadSeq {
		return fmt.Errorf("head_seq=%d != seeds+transfers+captures+voids+swept+2*fx+batch_entries (%d)", rep.HeadSeq, wantHeadSeq)
	}

	rank50 := (rep.TotalOperations*50 + 99) / 100
	if !(sumLT50 < rank50 && sumLE50 >= rank50) {
		return fmt.Errorf("pooled median proof failed for rank50=%d: sum(count_lt)=%d sum(count_le)=%d",
			rank50, sumLT50, sumLE50)
	}
	if rep.P50LatencyUs < minWinP50 || rep.P50LatencyUs > maxWinP50 {
		return fmt.Errorf("headline p50=%d outside window p50 range [%d, %d]", rep.P50LatencyUs, minWinP50, maxWinP50)
	}
	if rep.P95LatencyUs < minWinP95 || rep.P95LatencyUs > maxWinP95 {
		return fmt.Errorf("headline p95=%d outside window p95 range [%d, %d]", rep.P95LatencyUs, minWinP95, maxWinP95)
	}
	if rep.P99LatencyUs < minWinP99 || rep.P99LatencyUs > maxWinP99 {
		return fmt.Errorf("headline p99=%d outside window p99 range [%d, %d]", rep.P99LatencyUs, minWinP99, maxWinP99)
	}

	if !(qMinLT50 < rank50 && qMaxLE50 >= rank50) {
		return fmt.Errorf("quartile feasibility failed for p50=%d (rank=%d): minLT=%d maxLE=%d",
			rep.P50LatencyUs, rank50, qMinLT50, qMaxLE50)
	}
	rank95 := (rep.TotalOperations*95 + 99) / 100
	if !(qMinLT95 < rank95 && qMaxLE95 >= rank95) {
		return fmt.Errorf("quartile feasibility failed for p95=%d (rank=%d): minLT=%d maxLE=%d",
			rep.P95LatencyUs, rank95, qMinLT95, qMaxLE95)
	}
	rank99 := (rep.TotalOperations*99 + 99) / 100
	if !(qMinLT99 < rank99 && qMaxLE99 >= rank99) {
		return fmt.Errorf("quartile feasibility failed for p99=%d (rank=%d): minLT=%d maxLE=%d",
			rep.P99LatencyUs, rank99, qMinLT99, qMaxLE99)
	}

	if weightedR*2 >= totalN {
		weightedQ++
	}
	diff := weightedQ - rep.MeanLatencyUs
	if diff < 0 {
		diff = -diff
	}
	if diff > 1 {
		return fmt.Errorf("weighted window mean=%d diverges from headline mean_latency_us=%d by %d us (>1 us)",
			weightedQ, rep.MeanLatencyUs, diff)
	}

	slices.Sort(winP50s)
	wantWinP50Med := percentileInt64(winP50s, 50, 100)
	if rep.WindowP50MedianUs != wantWinP50Med {
		return fmt.Errorf("window_p50_median_us=%d != median(window.p50)=%d", rep.WindowP50MedianUs, wantWinP50Med)
	}

	return nil
}

func isLowerHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ValidateCommittedProvenance verifies complete, non-dirty provenance required for committed benchmark artifacts.
func ValidateCommittedProvenance(rep Report) error {
	p := rep.Provenance
	if !isLowerHex40(p.CodeGitSHA) {
		return fmt.Errorf("provenance.code_git_sha must be 40 lowercase hex chars, got %q", p.CodeGitSHA)
	}
	if p.GitDirty {
		return fmt.Errorf("provenance.git_dirty must be false for committed benchmark artifacts")
	}
	if strings.TrimSpace(p.GoVersion) == "" {
		return fmt.Errorf("provenance.go_version must be non-empty")
	}
	if strings.TrimSpace(p.GOOS) == "" {
		return fmt.Errorf("provenance.goos must be non-empty")
	}
	if strings.TrimSpace(p.GOARCH) == "" {
		return fmt.Errorf("provenance.goarch must be non-empty")
	}
	if p.CPUCount <= 0 {
		return fmt.Errorf("provenance.cpu_count must be positive, got %d", p.CPUCount)
	}
	if strings.TrimSpace(p.DriverModule) == "" {
		return fmt.Errorf("provenance.driver_module must be non-empty")
	}
	if strings.TrimSpace(p.EngineVersion) == "" {
		return fmt.Errorf("provenance.engine_version must be non-empty")
	}
	if _, err := time.Parse(time.RFC3339, p.RecordedAtUTC); err != nil {
		return fmt.Errorf("provenance.recorded_at_utc must be RFC3339, got %q: %w", p.RecordedAtUTC, err)
	}
	return nil
}
