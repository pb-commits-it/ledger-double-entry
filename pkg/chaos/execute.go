package chaos

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
	_ "modernc.org/sqlite"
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

// CollectProvenance gathers runtime, engine, and live git provenance for a chaos run.
// Git cleanliness fails closed (GitDirty=true) whenever live git status or HEAD cannot
// be verified, or when cfg.CodeGitSHA is explicitly provided and differs from live HEAD.
func CollectProvenance(ctx context.Context, cfg Config) Provenance {
	overrideSHA := strings.TrimSpace(cfg.CodeGitSHA)
	prov := Provenance{
		CodeGitSHA:    overrideSHA,
		GitDirty:      true,
		GoVersion:     runtime.Version(),
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
		CGOEnabled:    false,
		CPUCount:      runtime.NumCPU(),
		RecordedAtUTC: time.Now().UTC().Format(time.RFC3339),
	}

	targetMod := "modernc.org/sqlite"
	if cfg.Driver == "postgres" || cfg.Driver == "pgx" {
		targetMod = "github.com/jackc/pgx/v5"
	}
	var vcsRev string
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if dep.Path == targetMod {
				prov.DriverModule = dep.Path + "@" + dep.Version
				break
			}
		}
		for _, setting := range bi.Settings {
			if setting.Key == "vcs.revision" {
				vcsRev = strings.TrimSpace(setting.Value)
			}
		}
	}

	liveHead := ""
	headOK := false
	statusOK := false
	statusClean := false
	if modRoot, err := findModuleRoot(); err == nil {
		if out, gErr := exec.CommandContext(ctx, "git", "-C", modRoot, "rev-parse", "HEAD").Output(); gErr == nil {
			liveHead = strings.TrimSpace(string(out))
			headOK = liveHead != ""
		}
		if stOut, sErr := exec.CommandContext(ctx, "git", "-C", modRoot, "status", "--porcelain").Output(); sErr == nil {
			statusOK = true
			statusClean = len(strings.TrimSpace(string(stOut))) == 0
		}
	}
	if headOK && statusOK {
		if overrideSHA == "" {
			prov.CodeGitSHA = liveHead
			prov.GitDirty = !statusClean
		} else if overrideSHA == liveHead {
			prov.CodeGitSHA = overrideSHA
			prov.GitDirty = !statusClean
		} else {
			prov.CodeGitSHA = overrideSHA
			prov.GitDirty = true
		}
	} else {
		if prov.CodeGitSHA == "" && vcsRev != "" {
			prov.CodeGitSHA = vcsRev
		}
		prov.GitDirty = true
	}

	qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	switch cfg.Driver {
	case "postgres", "pgx":
		if conn, err := pgx.Connect(qCtx, cfg.DSN); err == nil {
			var ver string
			if err := conn.QueryRow(qCtx, "SHOW server_version").Scan(&ver); err == nil {
				prov.EngineVersion = strings.TrimSpace(ver)
			}
			_ = conn.Close(qCtx)
		}
	default:
		if db, err := sql.Open("sqlite", ":memory:"); err == nil {
			var ver string
			if err := db.QueryRowContext(qCtx, "SELECT sqlite_version()").Scan(&ver); err == nil {
				prov.EngineVersion = strings.TrimSpace(ver)
			}
			_ = db.Close()
		}
	}

	return prov
}

func executeWindowedChaos(ctx context.Context, cfg Config, cs *chaosState, sup *daemonSupervisor) (Report, error) {
	numWindows := 20
	if cfg.Txns < numWindows {
		numWindows = 1
	}
	latenciesUs := make([]int64, cfg.Txns)
	windows := make([]WindowSample, 0, numWindows)
	windowSorted := make([][]int64, 0, numWindows)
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
		windowSorted = append(windowSorted, winLats)
		windows = append(windows, WindowSample{
			Window:          win + 1,
			OpCount:         winCount,
			CompletedOps:    int64(opBase + winCount),
			DurationMs:      winDurMs,
			OpsPerSec:       int64(winCount) * 1000 / winDurMs,
			MinLatencyUs:    winLats[0],
			P25LatencyUs:    percentileInt64(winLats, 25, 100),
			P50LatencyUs:    percentileInt64(winLats, 50, 100),
			P75LatencyUs:    percentileInt64(winLats, 75, 100),
			P95LatencyUs:    percentileInt64(winLats, 95, 100),
			P99LatencyUs:    percentileInt64(winLats, 99, 100),
			MaxLatencyUs:    winLats[len(winLats)-1],
			MeanLatencyUs:   meanInt64(winLats),
			SigkillsInWin:   killsDone,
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
	return verifyPostChaosInvariants(ctx, cfg, cs, elapsedMs, totalKills, latenciesUs, recoveryMs, sweptCount, windows, windowSorted)
}

func fetchBalance(client *http.Client, baseURL, tenant, acctID string) (ledger.AccountBalance, error) {
	bResp, err := client.Get(baseURL + "/v1/accounts/" + acctID + "/balances?tenant_id=" + tenant)
	if err != nil {
		return ledger.AccountBalance{}, err
	}
	bRaw, _ := io.ReadAll(bResp.Body)
	_ = bResp.Body.Close()
	if bResp.StatusCode != http.StatusOK {
		return ledger.AccountBalance{}, fmt.Errorf("GET balance %s status=%d body=%s", acctID, bResp.StatusCode, string(bRaw))
	}
	var bal ledger.AccountBalance
	if err := json.Unmarshal(bRaw, &bal); err != nil {
		return ledger.AccountBalance{}, err
	}
	return bal, nil
}

func verifyPostChaosInvariants(
	ctx context.Context, cfg Config, cs *chaosState, elapsedMs int64, totalKills int,
	latenciesUs, recoveryMs []int64, sweptCount int, windows []WindowSample, windowSorted [][]int64,
) (Report, error) {
	auditClient := cs.auditClient
	if auditClient == nil {
		auditClient = cs.client
	}
	resp, err := auditClient.Get(cs.sup.URL() + "/v1/audit/verify?tenant_id=" + cs.tenant)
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
	seedEntries := cs.seedEntries
	if seedEntries <= 0 {
		seedEntries = 1
	}
	if receipt.Verified && receipt.HeadSeq >= uint64(seedEntries) {
		nonSweepEntries := uint64(
			seedEntries +
				cs.transfersPosted.Load() +
				cs.partialCaptures.Load() +
				cs.holdsVoided.Load() +
				2*cs.fxConversionsPosted.Load() +
				cs.batchEntriesPosted.Load(),
		)
		if receipt.HeadSeq >= nonSweepEntries {
			sweptCount = max(sweptCount, int(receipt.HeadSeq-nonSweepEntries))
		}
	}

	var sumWallets, leakedPending int64
	overdrafts, duplicates := 0, 0
	for w := 0; w < cfg.Wallets; w++ {
		wID := fmt.Sprintf("acct_w_%03d", w)
		bal, err := fetchBalance(auditClient, cs.sup.URL(), cs.tenant, wID)
		if err != nil {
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

	if cfg.EnableV02Mix {
		for _, poolID := range []string{"acct_fx_clearing_usd", "acct_fx_fee_usd"} {
			bal, err := fetchBalance(auditClient, cs.sup.URL(), cs.tenant, poolID)
			if err != nil {
				return Report{}, err
			}
			if bal.Available < 0 {
				overdrafts++
			}
			leakedPending += bal.PendingDebits + bal.PendingCredits
			sumWallets += bal.PostedNormal
		}
	}

	drift := sumWallets - int64(cfg.Wallets)*walletSeedMinor
	if drift < 0 {
		drift = -drift
	}

	var (
		outboxVerified uint64
		outboxGaps     int
		merkleVerified int
		pitOK          = true
	)
	if cfg.EnableV02Mix {
		var sumEUR int64
		for w := 0; w < cfg.Wallets; w++ {
			wID := fmt.Sprintf("acct_eur_w_%03d", w)
			bal, err := fetchBalance(auditClient, cs.sup.URL(), cs.tenant, wID)
			if err != nil {
				return Report{}, err
			}
			if bal.Available < 0 {
				overdrafts++
			}
			leakedPending += bal.PendingDebits + bal.PendingCredits
			if bal.PostedNormal != cs.eurWalletDeltas[w].Load() {
				duplicates++
			}
			sumEUR += bal.PostedNormal
		}
		for _, poolID := range []string{"acct_fx_clearing_eur", "acct_fx_rounding_eur"} {
			bal, err := fetchBalance(auditClient, cs.sup.URL(), cs.tenant, poolID)
			if err != nil {
				return Report{}, err
			}
			if bal.Available < 0 {
				overdrafts++
			}
			leakedPending += bal.PendingDebits + bal.PendingCredits
			sumEUR += bal.PostedNormal
		}
		eurDrift := sumEUR - eurSeedTotalMinor
		if eurDrift < 0 {
			eurDrift = -eurDrift
		}
		drift += eurDrift

		// Verify live outbox completeness & contiguity via GET /v1/outbox.
		var afterSeq uint64
		expectedSeq := uint64(1)
		for {
			oResp, err := auditClient.Get(fmt.Sprintf("%s/v1/outbox?tenant_id=%s&after_seq=%d&limit=1000", cs.sup.URL(), cs.tenant, afterSeq))
			if err != nil {
				return Report{}, fmt.Errorf("GET /v1/outbox: %w", err)
			}
			oRaw, _ := io.ReadAll(oResp.Body)
			_ = oResp.Body.Close()
			if oResp.StatusCode != http.StatusOK {
				return Report{}, fmt.Errorf("GET /v1/outbox status=%d body=%s", oResp.StatusCode, string(oRaw))
			}
			var page ledger.OutboxPage
			if err := json.Unmarshal(oRaw, &page); err != nil {
				return Report{}, fmt.Errorf("decode OutboxPage: %w", err)
			}
			for _, ev := range page.Events {
				if ev.EventSeq != expectedSeq {
					outboxGaps++
				}
				expectedSeq = ev.EventSeq + 1
				afterSeq = ev.EventSeq
			}
			if !page.HasMore || len(page.Events) == 0 {
				if afterSeq != receipt.OutboxHeadSeq || receipt.OutboxEventsChecked != receipt.OutboxHeadSeq {
					outboxGaps++
				}
				break
			}
		}
		outboxVerified = receipt.OutboxEventsChecked

		// Verify 3 offline anchored Merkle proofs (seq=1, seq=head/2, seq=head with anchor_seq=head/2)
		// plus point-in-time trial balance at head/2.
		if receipt.HeadSeq >= 2 && receipt.MerkleRoot != "" {
			mid := receipt.HeadSeq / 2
			proofURLs := []string{
				fmt.Sprintf("%s/v1/audit/proof?tenant_id=%s&seq=1", cs.sup.URL(), cs.tenant),
				fmt.Sprintf("%s/v1/audit/proof?tenant_id=%s&seq=%d", cs.sup.URL(), cs.tenant, mid),
				fmt.Sprintf("%s/v1/audit/proof?tenant_id=%s&seq=%d&anchor_seq=%d", cs.sup.URL(), cs.tenant, receipt.HeadSeq, mid),
			}
			for _, u := range proofURLs {
				pResp, err := auditClient.Get(u)
				if err != nil {
					return Report{}, fmt.Errorf("GET %s: %w", u, err)
				}
				pRaw, _ := io.ReadAll(pResp.Body)
				_ = pResp.Body.Close()
				if pResp.StatusCode != http.StatusOK {
					return Report{}, fmt.Errorf("GET %s status=%d body=%s", u, pResp.StatusCode, string(pRaw))
				}
				var bundle ledger.AuditProofBundle
				if err := json.Unmarshal(pRaw, &bundle); err != nil {
					return Report{}, fmt.Errorf("decode AuditProofBundle: %w", err)
				}
				vres, vErr := ledger.VerifyAuditProofAnchored(bundle, ledger.AnchorVerifyOptions{
					ExpectRoot: receipt.MerkleRoot,
				})
				if vErr == nil && vres.Verified && vres.Anchored {
					merkleVerified++
				}
			}

			tbResp, err := auditClient.Get(fmt.Sprintf("%s/v1/audit/trial-balance?tenant_id=%s&as_of_seq=%d", cs.sup.URL(), cs.tenant, mid))
			if err != nil {
				return Report{}, fmt.Errorf("GET /v1/audit/trial-balance: %w", err)
			}
			tbRaw, _ := io.ReadAll(tbResp.Body)
			_ = tbResp.Body.Close()
			var snap ledger.TrialBalanceSnapshot
			if tbResp.StatusCode != http.StatusOK || json.Unmarshal(tbRaw, &snap) != nil || snap.CutSeq != mid {
				pitOK = false
			} else {
				for _, tb := range snap.TrialBalances {
					if tb.PostedDebits != tb.PostedCredits {
						pitOK = false
					}
				}
			}
		}
	}

	slices.Sort(latenciesUs)
	slices.Sort(recoveryMs)

	headlineP50 := percentileInt64(latenciesUs, 50, 100)
	winP50s := make([]int64, len(windows))
	for i := range windows {
		ws := windowSorted[i]
		windows[i].CountLTHeadlineP50 = sort.Search(len(ws), func(j int) bool { return ws[j] >= headlineP50 })
		windows[i].CountLEHeadlineP50 = sort.Search(len(ws), func(j int) bool { return ws[j] > headlineP50 })
		winP50s[i] = windows[i].P50LatencyUs
	}
	slices.Sort(winP50s)

	v02OK := true
	if cfg.EnableV02Mix {
		v02OK = outboxGaps == 0 && outboxVerified > 0 && merkleVerified == 3 && pitOK
	}

	rep := Report{
		Driver: cfg.Driver, TenantID: cfg.TenantID,
		Provenance:             CollectProvenance(ctx, cfg),
		TotalOperations:        cfg.Txns,
		Workers:                cfg.Workers,
		Wallets:                cfg.Wallets,
		ElapsedMs:              elapsedMs,
		ThroughputOpsPerSec:    int64(cfg.Txns) * 1000 / elapsedMs,
		MeanLatencyUs:          meanInt64(latenciesUs),
		WindowP50MedianUs:      percentileInt64(winP50s, 50, 100),
		P50LatencyUs:           headlineP50,
		P95LatencyUs:           percentileInt64(latenciesUs, 95, 100),
		P99LatencyUs:           percentileInt64(latenciesUs, 99, 100),
		SigkillCycles:          totalKills,
		RecoveryMedianMs:       percentileInt64(recoveryMs, 50, 100),
		RecoveryMaxMs:          percentileInt64(recoveryMs, 100, 100),
		TransfersPosted:        cs.transfersPosted.Load(),
		PartialCaptures:        cs.partialCaptures.Load(),
		HoldsVoided:            cs.holdsVoided.Load(),
		ExpiredHoldsSwept:      sweptCount,
		OverdraftRejections:    cs.overdraftRejections.Load(),
		IdempotentReplays:      cs.idempotentReplays.Load(),
		ScheduledReplays:       cs.scheduledReplays.Load(),
		CrashRecoveryReplays:   cs.crashRecoveryReplays.Load(),
		NetworkRetries:         cs.networkRetries.Load(),
		OverdraftsLeaked:       overdrafts,
		DuplicatePostings:      duplicates,
		BrokenHashes:           brokenHashes,
		LeakedPendingMinor:     leakedPending,
		ConservationDriftMinor: drift,
		HeadSeq:                receipt.HeadSeq,
		HeadHash:               receipt.HeadHash,
		Verified:               receipt.Verified && overdrafts == 0 && duplicates == 0 && brokenHashes == 0 && leakedPending == 0 && drift == 0 && v02OK,
		Windows:                windows,
	}
	if cfg.EnableV02Mix {
		rep.SeedEntries = seedEntries
		rep.FXConversionsPosted = cs.fxConversionsPosted.Load()
		rep.BatchesPosted = cs.batchesPosted.Load()
		rep.BatchEntriesPosted = cs.batchEntriesPosted.Load()
		rep.OutboxEventsVerified = outboxVerified
		rep.OutboxGaps = outboxGaps
		rep.MerkleProofsVerified = merkleVerified
	}
	if !rep.Verified {
		return rep, fmt.Errorf("chaos invariants failed: %+v", rep)
	}
	if err := ValidateReportReconciliation(rep); err != nil {
		return rep, fmt.Errorf("chaos report reconciliation failed: %w", err)
	}
	return rep, nil
}
