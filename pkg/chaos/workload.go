package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

const (
	walletSeedMinor      int64 = 500_000     // $5,000.00 per USD wallet
	eurClearingSeedMinor int64 = 500_000_000 // EUR clearing pool for v0.2 FX mix
	eurRoundingSeedMinor int64 = 10_000_000  // EUR rounding pool for v0.2 FX mix
	eurSeedTotalMinor    int64 = eurClearingSeedMinor + eurRoundingSeedMinor
)

type chaosState struct {
	sup                  *daemonSupervisor
	client               *http.Client
	auditClient          *http.Client
	tenant               string
	wallets              int
	enableV02Mix         bool
	seedEntries          int64
	walletDeltas         []atomic.Int64
	eurWalletDeltas      []atomic.Int64
	transfersPosted      atomic.Int64
	partialCaptures      atomic.Int64
	holdsVoided          atomic.Int64
	fxConversionsPosted  atomic.Int64
	batchesPosted        atomic.Int64
	batchEntriesPosted   atomic.Int64
	overdraftRejections  atomic.Int64
	idempotentReplays    atomic.Int64
	scheduledReplays     atomic.Int64
	crashRecoveryReplays atomic.Int64
	networkRetries       atomic.Int64
}

func (cs *chaosState) postJSON(ctx context.Context, path, idemKey string, body []byte, scheduledReplay bool) (int, bool, []byte, error) {
	const maxNetRetries = 500
	for attempt := 0; attempt <= maxNetRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, false, nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cs.sup.URL()+path, bytes.NewReader(body))
		if err != nil {
			return 0, false, nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if idemKey != "" {
			req.Header.Set("Idempotency-Key", idemKey)
		}
		resp, err := cs.client.Do(req)
		if err != nil {
			cs.networkRetries.Add(1)
			backoff := 3 * time.Millisecond
			if attempt >= 20 {
				backoff = 10 * time.Millisecond
			}
			if attempt >= 80 {
				backoff = 25 * time.Millisecond
			}
			if attempt >= 160 {
				backoff = 50 * time.Millisecond
			}
			select {
			case <-ctx.Done():
				return 0, false, nil, ctx.Err()
			case <-time.After(backoff):
				continue
			}
		}
		respBytes, rErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rErr != nil {
			cs.networkRetries.Add(1)
			continue
		}
		replayed := resp.Header.Get("X-Idempotent-Replay") == "true"
		if replayed {
			cs.idempotentReplays.Add(1)
			if scheduledReplay {
				cs.scheduledReplays.Add(1)
			} else {
				cs.crashRecoveryReplays.Add(1)
			}
		}
		return resp.StatusCode, replayed, respBytes, nil
	}
	return 0, false, nil, fmt.Errorf("exhausted HTTP retries on %s (idem=%s)", path, idemKey)
}

func (cs *chaosState) createAccount(ctx context.Context, id, curr, normalSide string, nonNeg bool) error {
	body := fmt.Sprintf(
		`{"tenant_id":%q,"account_id":%q,"name":%q,"currency":%q,"normal_side":%q,"enforce_non_negative":%t}`,
		cs.tenant, id, id, curr, normalSide, nonNeg,
	)
	if code, _, out, err := cs.postJSON(ctx, "/v1/accounts", "", []byte(body), false); err != nil || (code != http.StatusCreated && code != http.StatusConflict) {
		return fmt.Errorf("create %s status=%d err=%v body=%s", id, code, err, out)
	}
	return nil
}

func (cs *chaosState) seedAccounts(ctx context.Context) error {
	if err := cs.createAccount(ctx, "acct_treasury", "USD", "debit_normal", false); err != nil {
		return err
	}
	legs := make([]ledger.Leg, 0, cs.wallets+1)
	legs = append(legs, ledger.Leg{AccountID: "acct_treasury", Direction: ledger.Debit, AmountMinor: int64(cs.wallets) * walletSeedMinor})
	for w := 0; w < cs.wallets; w++ {
		wID := fmt.Sprintf("acct_w_%03d", w)
		if err := cs.createAccount(ctx, wID, "USD", "credit_normal", true); err != nil {
			return err
		}
		legs = append(legs, ledger.Leg{AccountID: wID, Direction: ledger.Credit, AmountMinor: walletSeedMinor})
	}
	seedPayload, err := json.Marshal(map[string]any{"tenant_id": cs.tenant, "currency": "USD", "legs": legs})
	if err != nil {
		return err
	}
	code, _, out, err := cs.postJSON(ctx, "/v1/transfers", "chaos-seed-all", seedPayload, false)
	if err != nil || (code != http.StatusCreated && code != http.StatusOK) {
		return fmt.Errorf("seed wallets status=%d err=%v body=%s", code, err, out)
	}
	cs.seedEntries = 1

	if !cs.enableV02Mix {
		return nil
	}

	// v0.2 multi-currency FX accounts & EUR liquidity seed (seq 2).
	for _, a := range []struct {
		id, curr, side string
		nonNeg         bool
	}{
		{"acct_fx_clearing_usd", "USD", "credit_normal", true},
		{"acct_fx_fee_usd", "USD", "credit_normal", true},
		{"acct_treasury_eur", "EUR", "debit_normal", false},
		{"acct_fx_clearing_eur", "EUR", "credit_normal", true},
		{"acct_fx_rounding_eur", "EUR", "credit_normal", true},
	} {
		if err := cs.createAccount(ctx, a.id, a.curr, a.side, a.nonNeg); err != nil {
			return err
		}
	}
	for w := 0; w < cs.wallets; w++ {
		if err := cs.createAccount(ctx, fmt.Sprintf("acct_eur_w_%03d", w), "EUR", "credit_normal", true); err != nil {
			return err
		}
	}
	eurLegs := []ledger.Leg{
		{AccountID: "acct_treasury_eur", Direction: ledger.Debit, AmountMinor: eurSeedTotalMinor},
		{AccountID: "acct_fx_clearing_eur", Direction: ledger.Credit, AmountMinor: eurClearingSeedMinor},
		{AccountID: "acct_fx_rounding_eur", Direction: ledger.Credit, AmountMinor: eurRoundingSeedMinor},
	}
	eurPayload, err := json.Marshal(map[string]any{"tenant_id": cs.tenant, "currency": "EUR", "legs": eurLegs})
	if err != nil {
		return err
	}
	code, _, out, err = cs.postJSON(ctx, "/v1/transfers", "chaos-seed-eur", eurPayload, false)
	if err != nil || (code != http.StatusCreated && code != http.StatusOK) {
		return fmt.Errorf("seed EUR status=%d err=%v body=%s", code, err, out)
	}
	cs.seedEntries = 2
	return nil
}

func (cs *chaosState) executeOp(ctx context.Context, opIdx int) error {
	srcIdx := opIdx % cs.wallets
	dstIdx := (opIdx*7 + 3) % cs.wallets
	if dstIdx == srcIdx {
		dstIdx = (dstIdx + 1) % cs.wallets
	}
	srcAcct, dstAcct := fmt.Sprintf("acct_w_%03d", srcIdx), fmt.Sprintf("acct_w_%03d", dstIdx)

	switch {
	case opIdx%25 == 7:
		body := fmt.Sprintf(`{"tenant_id":%q,"currency":"USD","legs":[{"account_id":%q,"direction":"debit","amount_minor":90000000},{"account_id":%q,"direction":"credit","amount_minor":90000000}]}`, cs.tenant, srcAcct, dstAcct)
		code, _, out, err := cs.postJSON(ctx, "/v1/transfers", fmt.Sprintf("od-%07d", opIdx), []byte(body), false)
		if err != nil {
			return err
		}
		if code != http.StatusUnprocessableEntity {
			return fmt.Errorf("overdraft probe %d expected 422, got %d (%s)", opIdx, code, out)
		}
		cs.overdraftRejections.Add(1)
		return nil

	case opIdx%20 == 19:
		holdID := fmt.Sprintf("h_exp_%07d", opIdx)
		ttl, explicitVoid := 20*time.Millisecond, (opIdx/20)%2 == 0
		if explicitVoid {
			ttl = 10 * time.Minute
		}
		exp := time.Now().UTC().Add(ttl).Format(time.RFC3339Nano)
		hBody := fmt.Sprintf(`{"tenant_id":%q,"hold_id":%q,"debit_account_id":%q,"credit_account_id":%q,"currency":"USD","amount_minor":50,"expires_at":%q}`, cs.tenant, holdID, srcAcct, dstAcct, exp)
		code, _, out, err := cs.postJSON(ctx, "/v1/holds", fmt.Sprintf("hm-%07d", opIdx), []byte(hBody), false)
		if err != nil || code == http.StatusUnprocessableEntity {
			if code == http.StatusUnprocessableEntity {
				cs.overdraftRejections.Add(1)
			}
			return err
		}
		if code != http.StatusCreated && code != http.StatusOK {
			return fmt.Errorf("hold %d status=%d body=%s", opIdx, code, out)
		}
		if explicitVoid {
			vCode, _, vOut, vErr := cs.postJSON(ctx, "/v1/holds/"+holdID+"/void", fmt.Sprintf("hv-%07d", opIdx), []byte(fmt.Sprintf(`{"tenant_id":%q}`, cs.tenant)), false)
			if vErr != nil || (vCode != http.StatusCreated && vCode != http.StatusOK) {
				return fmt.Errorf("void %d status=%d err=%v body=%s", opIdx, vCode, vErr, vOut)
			}
			cs.holdsVoided.Add(1)
		}
		return nil

	case cs.enableV02Mix && opIdx%50 == 11:
		// Exact rational FX conversion: source=105, fee=5 -> net=100; rate=926/1000 -> base=92, delta=1, dest=93 EUR.
		dstEUR := fmt.Sprintf("acct_eur_w_%03d", dstIdx)
		body := fmt.Sprintf(
			`{"tenant_id":%q,"source_account_id":%q,"source_clearing_account_id":"acct_fx_clearing_usd","fee_account_id":"acct_fx_fee_usd","dest_clearing_account_id":"acct_fx_clearing_eur","dest_account_id":%q,"rounding_account_id":"acct_fx_rounding_eur","source_currency":"USD","dest_currency":"EUR","source_amount_minor":105,"fee_minor":5,"rate_num":926,"rate_den":1000,"rounding_mode":"half_even"}`,
			cs.tenant, srcAcct, dstEUR,
		)
		code, _, out, err := cs.postJSON(ctx, "/v1/fx/convert", fmt.Sprintf("fx-%07d", opIdx), []byte(body), false)
		if err != nil || code == http.StatusUnprocessableEntity {
			if code == http.StatusUnprocessableEntity {
				cs.overdraftRejections.Add(1)
			}
			return err
		}
		if code != http.StatusCreated && code != http.StatusOK {
			return fmt.Errorf("fx convert %d status=%d body=%s", opIdx, code, out)
		}
		cs.walletDeltas[srcIdx].Add(-105)
		cs.eurWalletDeltas[dstIdx].Add(93)
		cs.fxConversionsPosted.Add(1)
		return nil

	case cs.enableV02Mix && opIdx%50 == 23:
		// Atomic 2-entry batch: entry 1 moves 15 USD src->dst, entry 2 moves 10 USD dst->next.
		nextIdx := (dstIdx + 1) % cs.wallets
		nextAcct := fmt.Sprintf("acct_w_%03d", nextIdx)
		body := fmt.Sprintf(
			`{"tenant_id":%q,"entries":[{"currency":"USD","legs":[{"account_id":%q,"direction":"debit","amount_minor":15},{"account_id":%q,"direction":"credit","amount_minor":15}]},{"currency":"USD","legs":[{"account_id":%q,"direction":"debit","amount_minor":10},{"account_id":%q,"direction":"credit","amount_minor":10}]}]}`,
			cs.tenant, srcAcct, dstAcct, dstAcct, nextAcct,
		)
		code, _, out, err := cs.postJSON(ctx, "/v1/batches", fmt.Sprintf("bat-%07d", opIdx), []byte(body), false)
		if err != nil || code == http.StatusUnprocessableEntity {
			if code == http.StatusUnprocessableEntity {
				cs.overdraftRejections.Add(1)
			}
			return err
		}
		if code != http.StatusCreated && code != http.StatusOK {
			return fmt.Errorf("batch %d status=%d body=%s", opIdx, code, out)
		}
		cs.walletDeltas[srcIdx].Add(-15)
		cs.walletDeltas[dstIdx].Add(5)
		cs.walletDeltas[nextIdx].Add(10)
		cs.batchesPosted.Add(1)
		cs.batchEntriesPosted.Add(2)
		return nil

	case opIdx%12 == 5:
		holdID := fmt.Sprintf("h_cap_%07d", opIdx)
		exp := time.Now().UTC().Add(15 * time.Minute).Format(time.RFC3339Nano)
		hBody := fmt.Sprintf(`{"tenant_id":%q,"hold_id":%q,"debit_account_id":%q,"credit_account_id":%q,"currency":"USD","amount_minor":120,"expires_at":%q}`, cs.tenant, holdID, srcAcct, dstAcct, exp)
		code, _, out, err := cs.postJSON(ctx, "/v1/holds", fmt.Sprintf("hc-place-%07d", opIdx), []byte(hBody), false)
		if err != nil || code == http.StatusUnprocessableEntity {
			if code == http.StatusUnprocessableEntity {
				cs.overdraftRejections.Add(1)
			}
			return err
		}
		if code != http.StatusCreated && code != http.StatusOK {
			return fmt.Errorf("place hold %d status=%d body=%s", opIdx, code, out)
		}
		cCode, _, cOut, cErr := cs.postJSON(ctx, "/v1/holds/"+holdID+"/capture", fmt.Sprintf("hc-cap-%07d", opIdx), []byte(fmt.Sprintf(`{"tenant_id":%q,"amount_minor":75}`, cs.tenant)), false)
		if cErr != nil || (cCode != http.StatusCreated && cCode != http.StatusOK) {
			return fmt.Errorf("capture hold %d status=%d err=%v body=%s", opIdx, cCode, cErr, cOut)
		}
		cs.walletDeltas[srcIdx].Add(-75)
		cs.walletDeltas[dstIdx].Add(75)
		cs.partialCaptures.Add(1)
		return nil

	default:
		amt := int64((opIdx % 40) + 1)
		idem := fmt.Sprintf("tx-%07d", opIdx)
		body := fmt.Sprintf(`{"tenant_id":%q,"currency":"USD","legs":[{"account_id":%q,"direction":"debit","amount_minor":%d},{"account_id":%q,"direction":"credit","amount_minor":%d}]}`, cs.tenant, srcAcct, amt, dstAcct, amt)
		code, _, out, err := cs.postJSON(ctx, "/v1/transfers", idem, []byte(body), false)
		if err != nil || code == http.StatusUnprocessableEntity {
			if code == http.StatusUnprocessableEntity {
				cs.overdraftRejections.Add(1)
			}
			return err
		}
		if code != http.StatusCreated && code != http.StatusOK {
			return fmt.Errorf("transfer %d status=%d body=%s", opIdx, code, out)
		}
		cs.walletDeltas[srcIdx].Add(-amt)
		cs.walletDeltas[dstIdx].Add(amt)
		cs.transfersPosted.Add(1)
		if opIdx%30 == 0 {
			rCode, replayed, rOut, rErr := cs.postJSON(ctx, "/v1/transfers", idem, []byte(body), true)
			if rErr != nil || rCode != http.StatusOK || !replayed {
				return fmt.Errorf("replay %s code=%d replayed=%v err=%v body=%s", idem, rCode, replayed, rErr, rOut)
			}
		}
		return nil
	}
}
