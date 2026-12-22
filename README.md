# ledger-double-entry

Crash-safe double-entry accounting, two-phase authorization holds, and SHA-256 hash-chained journal engine in pure Go (`CGO_ENABLED=0`), backed by SQLite WAL (`modernc.org/sqlite`) and PostgreSQL `14–17` (`pgx/v5`).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/ledger-double-entry-plate-dark.svg">
  <img alt="ledger-double-entry engineering plate showing write-path invariants and 100,000-operation SIGKILL chaos trace" src="assets/ledger-double-entry-plate.svg" width="100%">
</picture>

## Why This Exists

Most application ledgers fail under concurrency or process crashes in one of five ways:

1. **Floating-point representation drift:** Storing or decoding monetary amounts through IEEE-754 `float64` silently loses exactness on fractional minor units. Every amount in `ledger-double-entry` is a signed 64-bit integer minor unit (`int64`, e.g. cents or satoshis) guarded by `CheckedAddInt64` / `CheckedSubInt64` overflow checks, and `ledgerd` decodes JSON with `UseNumber()` so fractional or scientific-notation numbers (`12.5`, `1e2`) are rejected with `400 Bad Request` at the wire boundary.
2. **Concurrent pending-hold over-allocation & partial-capture leaks:** Checking available balance outside the write lock allows 20 parallel `$60` holds against a `$100` wallet to pass simultaneously; capturing `$45` of a `$60` hold without releasing the remaining `$15` permanently strands funds in `pending`. Each account maintains four non-negative integer buckets (`posted_debits`, `posted_credits`, `pending_debits`, `pending_credits`), derives `Available = PostedNormal - PendingOutflow` (never counting pending inflows as spendable prior to capture), and releases `100%` of `held_amount` on partial capture, void, or deterministic expiry sweep.
3. **Symmetric transfer deadlocks & locale collation mismatch:** Concurrent `acct_A -> acct_B` and `acct_B -> acct_A` transfers deadlock unless every transaction locks rows in a global total order. Even `ORDER BY account_id ASC` can disagree with application sorting when PostgreSQL uses a dictionary ICU/glibc locale (`en_US.UTF-8` vs raw UTF-8 bytes on `-` and `_`). `pkg/ledger/postgres` deduplicates and sorts account IDs in raw UTF-8 byte order, locks strictly along `Level 1 (accounts ORDER BY account_id COLLATE "C" ASC FOR UPDATE) -> Level 2 (holds FOR UPDATE) -> Level 3 (tenant_heads FOR UPDATE)`, and transparently retries `SQLSTATE 40001` (`serialization_failure`) and `40P01` (`deadlock_detected`).
4. **The post-commit / pre-response `SIGKILL` window:** If `kill -9` terminates the HTTP server microseconds after SQLite WAL or PostgreSQL commits a transaction—before the HTTP `201` socket write completes—a retrying client will double-charge the account unless the idempotency record committed atomically inside the same database transaction. Every mutating operation binds `(tenant_id, idempotency_key)` to a length-prefixed `SHA-256` commitment of the canonical request inside the write transaction (`201 Created` on commit, `200 OK` on exact replay, `409 Conflict` on payload mutation).
5. **Silent post-hoc database mutation:** Both SQLite and PostgreSQL schemas install `BEFORE UPDATE` and `BEFORE DELETE` triggers on `journal_entries` and `ledger_postings` (`RAISE(ABORT)` / `SQLSTATE 23000`); corrections occur exclusively via compensating entries. `VerifyIntegrity` runs an $O(\text{accounts})$-memory streaming merge-join inside a read-only MVCC snapshot (`RepeatableRead`), recomputing `entry_hash = SHA256(u64be(seq) || prev_hash[32] || tenant_id || idem_key || currency || i64be(committed_ns) || canonical_legs)` and pinpointing the exact `corrupted_seq` if a single cent is altered or a row is dropped.

## Architecture & Repository Layout

```text
ledger-double-entry/
├── api/openapi.yaml              # OpenAPI 3.1.0 HTTP/JSON wire specification
├── assets/                       # Light & dark engineering plates generated from measured chaos JSON
├── benchmarks/                   # Recorded 100,000-operation SIGKILL chaos benchmark artifact
├── cmd/
│   ├── ledgerd/main.go           # Loopback-first (127.0.0.1) HTTP/JSON server (/v1/accounts, /transfers, /holds, /audit/verify)
│   └── ledgerctl/                # CLI: migrate | verify-chain | trial-balance | chaos-bench
├── pkg/
│   ├── ledger/                   # Engine contract, overflow-checked int64 math, canonical validation, streaming SHA-256 auditor
│   │   ├── sqlite/               # Pure-Go modernc.org/sqlite WAL store (BEGIN IMMEDIATE + append-only triggers)
│   │   └── postgres/             # pgx/v5 PostgreSQL 14–17 store (COLLATE "C" FOR UPDATE + 40001 retry)
│   ├── httpapi/                  # Strict JSON codec (<= 1 MiB cap, UseNumber), loopback guard, and handlers
│   └── chaos/                    # Real ledgerd subprocess SIGKILL supervisor and ground-truth conservation verifier
└── tests/                        # Holds lifecycle, 64-goroutine deadlock symmetry, tamper detection, HTTP/CLI, and SIGKILL tests
```

## Measured `100,000`-Operation `SIGKILL` Chaos Results

Recorded with `CGO_ENABLED=0` (`go1.26.5 darwin/arm64`, pure-Go `modernc.org/sqlite` WAL) driving a live `ledgerd` child process over loopback HTTP/1.1 keep-alive (`32` concurrent workers across `64` guarded `enforce_non_negative = true` wallets) while killing `ledgerd` `15` times mid-flight with `SIGKILL` (`benchmarks/sqlite-100k-sigkill.json`):

| Metric | Measured Value |
|---|---|
| Total concurrent operations | `100,000` (`83,000` transfers · `8,000` partial hold captures · `2,500` explicit voids · `2,500` expiring holds · `4,000` overdraft probes) |
| Sustained throughput (incl. `15` `SIGKILL` restarts) | `1,464 ops/s` (`68.29 s` total wall-clock; `3,646 ops/s` Window 1 peak, `1,165–3,646 ops/s` across `20` windows) |
| Client end-to-end latency (`p50` / `p95` / `p99`) | `19.2 ms` / `42.8 ms` / `56.9 ms` (includes socket-drop backoff & WAL recovery windows) |
| Live `SIGKILL` crash/recovery cycles | `15` (`26 ms` median WAL reopen + `/healthz` readiness, `50 ms` max) |
| Idempotent replays (`200 OK`) | `3,336` (`3,334` scheduled + `2` genuine mid-`SIGKILL` post-WAL-commit / pre-HTTP-response replays) |
| Dropped-socket HTTP retries | `3,573` |
| Guarded overdraft probes rejected (`422`) | `4,000` |
| Hash-chained journal entries verified | `96,001` (`head_hash: 181520e49c60...e1db5d`) |
| **Overdrafts leaked** | **`0`** |
| **Duplicate postings** | **`0`** |
| **Broken SHA-256 chain links** | **`0`** |
| **Leaked pending hold cents** | **`0`** |
| **Trial-balance & client conservation drift** | **`0 cents ($0.00)`** |

### Trade-offs & What Did Not Work

- **SQLite deferred `BEGIN` under concurrency:** Standard `database/sql` `BeginTx` issues a deferred `BEGIN` in SQLite; when two goroutines read first and both attempt to upgrade to a write lock, SQLite immediately aborts with `SQLITE_BUSY` without honoring `busy_timeout`. `pkg/ledger/sqlite` bypasses deferred upgrades by issuing explicit `BEGIN IMMEDIATE` over a persistent mutex-guarded writer `*sql.Conn`.
- **Single-writer WAL throughput taper vs PostgreSQL:** Because SQLite serializes writers per database file, single-node HTTP throughput tapers from `3,646 ops/s` in the first `5,000` operations to `1,292 ops/s` at `100,000` operations as four secondary/unique B-trees (`journal_entries`, `ledger_postings`, `holds`, `idempotency_keys`) grow past `96,000` rows. Workloads requiring parallel multi-writer scaling across disjoint account pairs should run `--driver postgres`, where `FOR UPDATE` locks only the participating account rows.

## Quickstart & Reproduction

### 1. Run unit, race-detector, tamper-detection, and deadlock-symmetry suites

```bash
go test -race -count=1 ./...
```

### 2. Reproduce the `100,000`-operation `SIGKILL` chaos suite

```bash
# SQLite WAL (0 external dependencies)
go run ./cmd/ledgerctl chaos-bench \
  --driver sqlite \
  --txns 100000 \
  --workers 32 \
  --sigkill-cycles 15 \
  --json-out /tmp/sqlite-chaos.json

# PostgreSQL 14–17
DATABASE_URL="postgres://postgres:testpassword@127.0.0.1:5432/postgres?sslmode=disable" \
  go run ./cmd/ledgerctl chaos-bench \
    --driver postgres \
    --txns 100000 \
    --workers 32 \
    --sigkill-cycles 10
```

### 3. Run `ledgerd` locally (binds `127.0.0.1:8080` by default)

```bash
go run ./cmd/ledgerd --driver sqlite --dsn ./ledger.db --addr 127.0.0.1:8080
```

`ledgerd` refuses wildcard (`0.0.0.0`, `::`) or non-loopback interfaces unless `--allow-non-loopback` is passed explicitly.

```bash
# Create accounts
curl -sS -X POST http://127.0.0.1:8080/v1/accounts \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_cash","name":"Operating Cash","currency":"USD","normal_side":"debit_normal","enforce_non_negative":false}'

curl -sS -X POST http://127.0.0.1:8080/v1/accounts \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_alice","name":"Alice Wallet","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}'

# Post an idempotent $100.00 funding transfer (10,000 cents)
curl -sS -X POST http://127.0.0.1:8080/v1/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"tenant_id":"demo","currency":"USD","legs":[{"account_id":"acct_cash","direction":"debit","amount_minor":10000},{"account_id":"acct_alice","direction":"credit","amount_minor":10000}]}'

# Stream-verify the SHA-256 journal chain and trial balance
go run ./cmd/ledgerctl verify-chain --driver sqlite --dsn ./ledger.db --tenant demo
```

## Embeddable Go Library Usage

```go
store, err := sqlite.Open(ctx, "./ledger.db")
if err != nil {
    log.Fatal(err)
}
defer store.Close()

entry, err := store.PostTransfer(ctx, ledger.PostCommand{
    TenantID:       "demo",
    IdempotencyKey: "inv-2026-0001",
    Currency:       "USD",
    Legs: []ledger.Leg{
        {AccountID: "acct_alice", Direction: ledger.Debit, AmountMinor: 2500},
        {AccountID: "acct_merchant", Direction: ledger.Credit, AmountMinor: 2500},
    },
})
```

## License

MIT — see [LICENSE](LICENSE).
