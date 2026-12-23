package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

// SweepUntilDrained repeatedly invokes sweepBatch(batchLimit) until a batch returns 0 swept holds,
// preventing single-request client timeouts on large backlogs and accumulating the total drained.
func SweepUntilDrained(ctx context.Context, batchLimit int, sweepBatch func(limit int) (int, error)) (int, error) {
	if batchLimit <= 0 {
		batchLimit = 500
	}
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		n, err := sweepBatch(batchLimit)
		if err != nil {
			return total, err
		}
		total += n
		if n == 0 {
			return total, nil
		}
	}
}

func executeWindowedChaos(ctx context.Context, cfg Config, cs *chaosState, sup *daemonSupervisor) (Report, error) {
	numWindows := 20
	if cfg.Txns < numWindows {
		numWindows = 1
	}
	latenciesUs := make([]int64, cfg.Txns)
	windows := make([]WindowSample, 0, numWindows)
	recoveryMs := make([]int64, 0, cfg.SigkillCycles)
	totalKills := 0

	startAll := time.Now()
	opBase := 0
	for win := 0; win < numWindows; win++ {
		winCount := cfg.Txns / numWindows
		if win == numWindows-1 {
			winCount = cfg.Txns - opBase
		}
		killsTarget := ((win+1)*cfg.SigkillCycles)/numWindows - (win*cfg.SigkillCycles)/numWindows
		winStart := time.Now()
		replaysBefore := cs.idempotentReplays.Load()

		var nextOffset atomic.Int64
		var wg sync.WaitGroup
		errCh := make(chan error, cfg.Workers+1)
		for w := 0; w < cfg.Workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					off := int(nextOffset.Add(1) - 1)
					if off >= winCount {
						return
					}
					opIdx := opBase + off
					t0 := time.Now()
					if err := cs.executeOp(ctx, opIdx); err != nil {
						select {
						case errCh <- err:
						default:
						}
						return
					}
					latenciesUs[opIdx] = max(time.Since(t0).Microseconds(), 1)
				}
			}()
		}

		killsDone := 0
		for k := 0; k < killsTarget; k++ {
			threshold := int64(((k + 1) * winCount) / (killsTarget + 2))
			for nextOffset.Load() < threshold {
				time.Sleep(500 * time.Microsecond)
			}
			recDur, kErr := sup.KillAndRestart(ctx)
			if kErr != nil {
				errCh <- kErr
				break
			}
			recoveryMs = append(recoveryMs, max(recDur.Milliseconds(), 1))
			killsDone++
			totalKills++
		}

		wg.Wait()
		close(errCh)
		if err, ok := <-errCh; ok {
			return Report{}, err
		}

		winDurMs := max(time.Since(winStart).Milliseconds(), 1)
		winLats := append([]int64(nil), latenciesUs[opBase:opBase+winCount]...)
		slices.Sort(winLats)
		windows = append(windows, WindowSample{
			Window: win + 1, CompletedOps: int64(opBase + winCount), DurationMs: winDurMs,
			OpsPerSec: int64(winCount) * 1000 / winDurMs, P50LatencyUs: percentileInt64(winLats, 50, 100),
			P95LatencyUs: percentileInt64(winLats, 95, 100), SigkillsInWin: killsDone,
			ReplaysInWindow: cs.idempotentReplays.Load() - replaysBefore,
		})
		opBase += winCount
	}
	elapsedMs := max(time.Since(startAll).Milliseconds(), 1)

	time.Sleep(40 * time.Millisecond)
	sweptCount, err := SweepUntilDrained(ctx, 500, func(batchLimit int) (int, error) {
		body := []byte(fmt.Sprintf(`{"tenant_id":%q,"limit":%d}`, cs.tenant, batchLimit))
		sCode, _, sOut, pErr := cs.postJSON(ctx, "/v1/holds/sweep", "", body, false)
		if pErr != nil || sCode != http.StatusOK {
			return 0, fmt.Errorf("final hold sweep failed status=%d err=%v body=%s", sCode, pErr, sOut)
		}
		var sweepResp struct {
			Swept int `json:"swept"`
		}
		return sweepResp.Swept, json.Unmarshal(sOut, &sweepResp)
	})
	if err != nil {
		return Report{}, err
	}
	return verifyPostChaosInvariants(ctx, cfg, cs, elapsedMs, totalKills, latenciesUs, recoveryMs, sweptCount, windows)
}

func verifyPostChaosInvariants(
	_ context.Context, cfg Config, cs *chaosState, elapsedMs int64, totalKills int,
	latenciesUs, recoveryMs []int64, sweptCount int, windows []WindowSample,
) (Report, error) {
	resp, err := cs.client.Get(cs.sup.URL() + "/v1/audit/verify?tenant_id=" + cs.tenant)
	if err != nil {
		return Report{}, fmt.Errorf("GET /v1/audit/verify: %w", err)
	}
	vBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var receipt ledger.AuditReceipt
	if err := json.Unmarshal(vBytes, &receipt); err != nil {
		return Report{}, fmt.Errorf("decode AuditReceipt: %w (%s)", err, string(vBytes))
	}
	brokenHashes := 0
	if !receipt.Verified || resp.StatusCode != http.StatusOK {
		brokenHashes = 1
	}
	if receipt.Verified && receipt.HeadSeq >= 1 {
		nonSweepEntries := uint64(1 + cs.transfersPosted.Load() + cs.partialCaptures.Load() + cs.holdsVoided.Load())
		if receipt.HeadSeq >= nonSweepEntries {
			sweptCount = max(sweptCount, int(receipt.HeadSeq-nonSweepEntries))
		}
	}

	var sumWallets, leakedPending int64
	overdrafts, duplicates := 0, 0
	for w := 0; w < cfg.Wallets; w++ {
		wID := fmt.Sprintf("acct_w_%03d", w)
		bResp, err := cs.client.Get(cs.sup.URL() + "/v1/accounts/" + wID + "/balances?tenant_id=" + cs.tenant)
		if err != nil {
			return Report{}, err
		}
		bRaw, _ := io.ReadAll(bResp.Body)
		_ = bResp.Body.Close()
		var bal ledger.AccountBalance
		if err := json.Unmarshal(bRaw, &bal); err != nil {
			return Report{}, err
		}
		if bal.Available < 0 {
			overdrafts++
		}
		leakedPending += bal.PendingDebits + bal.PendingCredits
		if bal.PostedNormal != walletSeedMinor+cs.walletDeltas[w].Load() {
			duplicates++
		}
		sumWallets += bal.PostedNormal
	}

	drift := sumWallets - int64(cfg.Wallets)*walletSeedMinor
	if drift < 0 {
		drift = -drift
	}
	slices.Sort(latenciesUs)
	slices.Sort(recoveryMs)

	rep := Report{
		Driver: cfg.Driver, TenantID: cfg.TenantID, TotalOperations: cfg.Txns,
		Workers: cfg.Workers, Wallets: cfg.Wallets, ElapsedMs: elapsedMs,
		ThroughputOpsPerSec: int64(cfg.Txns) * 1000 / elapsedMs,
		P50LatencyUs:        percentileInt64(latenciesUs, 50, 100),
		P95LatencyUs:        percentileInt64(latenciesUs, 95, 100),
		P99LatencyUs:        percentileInt64(latenciesUs, 99, 100),
		SigkillCycles:       totalKills, RecoveryMedianMs: percentileInt64(recoveryMs, 50, 100),
		RecoveryMaxMs:   percentileInt64(recoveryMs, 100, 100),
		TransfersPosted: cs.transfersPosted.Load(), PartialCaptures: cs.partialCaptures.Load(),
		HoldsVoided: cs.holdsVoided.Load(), ExpiredHoldsSwept: sweptCount,
		OverdraftRejections: cs.overdraftRejections.Load(), IdempotentReplays: cs.idempotentReplays.Load(),
		ScheduledReplays: cs.scheduledReplays.Load(), CrashRecoveryReplays: cs.crashRecoveryReplays.Load(),
		NetworkRetries: cs.networkRetries.Load(), OverdraftsLeaked: overdrafts,
		DuplicatePostings: duplicates, BrokenHashes: brokenHashes,
		LeakedPendingMinor: leakedPending, ConservationDriftMinor: drift,
		HeadSeq: receipt.HeadSeq, HeadHash: receipt.HeadHash,
		Verified: receipt.Verified && overdrafts == 0 && duplicates == 0 && brokenHashes == 0 && leakedPending == 0 && drift == 0,
		Windows:  windows,
	}
	if !rep.Verified {
		return rep, fmt.Errorf("chaos invariants failed: %+v", rep)
	}
	return rep, nil
}
