# ledger-double-entry

Double-entry accounting, two-phase authorization holds, and SHA-256 hash-chained journal engine in pure Go (`CGO_ENABLED=0`, `go.mod` `1.24`), backed by SQLite WAL (`modernc.org/sqlite`) and PostgreSQL (`pgx/v5`; SQL schema targets PostgreSQL `14+` primitives, verified locally via `./scripts/verify.sh` across PostgreSQL `14–17` Docker containers and a live `100,000`-op `SIGKILL` chaos run on PostgreSQL `17.12`).

> **Scope, Authentication & Failure-Model Boundaries:**
> - **Unauthenticated local loopback engine:** `ledgerd` is a local library and loopback HTTP/JSON daemon (`127.0.0.1` by default, requiring `--allow-non-loopback` to bind elsewhere). It has **no built-in authentication**, and it is **not hardened or benchmarked for direct internet or production exposure**. `tenant_id` is a data-partitioning namespace rather than an authentication or authorization boundary; callers deploying `ledgerd` beyond single-user loopback must place authentication, access control, and TLS termination in front of it.
> - **Process-crash (`SIGKILL`) safety:** "Crash-safe" in this repository means **surviving `SIGKILL` of the `ledgerd` server process** mid-transaction across tested SQLite WAL and PostgreSQL workloads. It **does not claim protection against un-fsynced host power loss, faulty storage firmware, or full-disk I/O errors**.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/ledger-double-entry-plate-dark.svg">
  <img alt="ledger-double-entry engineering plate showing write-path invariants and two 100,000-operation SIGKILL chaos runs (25 SIGKILLs total)" src="assets/ledger-double-entry-plate.svg" width="100%">
</picture>

## Why This Exists

Most application ledgers fail under concurrency or server process crashes in one of six ways:

1. **Floating-point representation drift:** Storing or decoding monetary amounts through IEEE-754 `float64` silently loses exactness on fractional minor units. Every amount in `ledger-double-entry` is a signed 64-bit integer minor unit (`int64`, e.g. cents or satoshis) guarded by `CheckedAddInt64` / `CheckedSubInt64` overflow checks, and `ledgerd` decodes JSON with `UseNumber()` so fractional or scientific-notation numbers (`12.5`, `1e2`) are rejected with `400 Bad Request` at the wire boundary.
2. **Concurrent pending-hold over-allocation & partial-capture leaks:** Checking available balance outside the write lock allows 20 parallel `$60` holds against a `$100` wallet to pass simultaneously; capturing `$45` of a `$60` hold without releasing the remaining `$15` permanently strands funds in `pending`. Each account maintains four non-negative integer buckets (`posted_debits`, `posted_credits`, `pending_debits`, `pending_credits`), derives `Available = PostedNormal - PendingOutflow` (never counting pending inflows as spendable prior to capture), clamps expiry sweeps to wall-clock `now`, and releases `100%` of `held_amount` on partial capture, void, or deterministic expiry sweep.
3. **Symmetric transfer deadlocks & locale collation mismatch:** Concurrent `acct_A -> acct_B` and `acct_B -> acct_A` transfers deadlock unless every transaction locks rows in a global total order. Even `ORDER BY account_id ASC` can disagree with application sorting when PostgreSQL uses an ICU/glibc dictionary locale (`en_US.UTF-8` vs raw UTF-8 bytes on `-` and `_`). `pkg/ledger/postgres` deduplicates and sorts account IDs in raw UTF-8 byte order, locks strictly along `Level 1 (accounts ORDER BY account_id COLLATE "C" ASC FOR UPDATE) -> Level 2 (holds FOR UPDATE) -> Level 3 (tenant_heads FOR UPDATE)`, re-checks `idempotency_keys` immediately after acquiring `Level 1` locks, and transparently retries `SQLSTATE 40001` (`serialization_failure`) and `40P01` (`deadlock_detected`).
4. **The post-commit / pre-response `SIGKILL` window:** If `kill -9` terminates the HTTP server microseconds after SQLite WAL or PostgreSQL commits a transaction—before the HTTP `201` socket write completes—a retrying client will double-charge the account unless the idempotency record committed atomically inside the same database transaction. Every transfer and hold-lifecycle mutation (`POST /v1/transfers`, `POST /v1/holds`, `POST /v1/holds/{id}/capture`, `POST /v1/holds/{id}/void`) requires the `Idempotency-Key` HTTP header bound to a length-prefixed `SHA-256` commitment of the canonical request inside the write transaction (`201 Created` on commit, `200 OK` on exact replay, `409 Conflict` on payload mutation); `POST /v1/accounts` enforces uniqueness on `(tenant_id, account_id)` (`409 Conflict` on duplicate) and `POST /v1/holds/sweep` uses deterministic per-hold internal sweep keys (`_sys_sweep:<hold_id>`).
5. **Loopback CSRF & DNS rebinding:** Localhost daemons that accept `text/plain` bodies or arbitrary `Host` headers can be driven by cross-origin browser pages. `ledgerd` binds `127.0.0.1` by default, rejects non-loopback `Host` headers (`403 Forbidden`), rejects cross-origin `Origin` / `Sec-Fetch-Site: cross-site` requests (`403 Forbidden`), requires `Content-Type: application/json` (`415`) on all `POST` endpoints, and requires the `Idempotency-Key` HTTP header on transfer and hold-lifecycle mutations (`POST /v1/transfers`, `/v1/holds`, `/v1/holds/{id}/capture`, `/v1/holds/{id}/void`).
6. **Silent post-hoc database mutation:** Both SQLite and PostgreSQL schemas install `BEFORE UPDATE` and `BEFORE DELETE` triggers (plus `BEFORE TRUNCATE` statement triggers on PostgreSQL) on `journal_entries` and `ledger_postings` (`RAISE(ABORT)` / `SQLSTATE 23000`). `VerifyIntegrity` runs a single-query `LEFT JOIN` stream inside a read-only MVCC snapshot (`RepeatableRead`), recomputing `entry_hash` over all length-prefixed header fields (`seq`, `prev_hash`, `entry_id`, `entry_type`, `tenant_id`, `idem_key`, `hold_id`, `currency`, `committed_ns`, `metadata_json`) and `canonical_legs` to pinpoint the exact `corrupted_seq` on tampering or unanchored row drops. To detect full tail-plus-head rollback by an attacker with raw disk write access, pass an external anchor (`ledgerctl verify-chain --expect-seq <N> --expect-hash <hex>`).

## Architecture & Repository Layout

```text
ledger-double-entry/
├── api/openapi.yaml              # OpenAPI 3.1.0 HTTP/JSON wire specification
├── assets/                       # Light & dark engineering plates + SIL OFL 1.1 font notices (FONTS.md)
├── benchmarks/                   # Recorded 100,000-op SIGKILL chaos artifacts (SQLite WAL & PostgreSQL 17.12)
├── cmd/
│   ├── ledgerd/main.go           # Loopback-first (127.0.0.1) unauthenticated HTTP/JSON server
│   └── ledgerctl/                # CLI: migrate | verify-chain | trial-balance | chaos-bench
├── pkg/
│   ├── ledger/                   # Engine contract, overflow-checked int64 math, canonical validation, streaming SHA-256 auditor
│   │   ├── sqlite/               # Pure-Go modernc.org/sqlite WAL store (BEGIN IMMEDIATE + append-only triggers)
│   │   └── postgres/             # pgx/v5 PostgreSQL store (14+ SQL primitives; verified on PG 14–17)
│   ├── httpapi/                  # Loopback Host/CSRF guards, strict JSON codec (<= 1 MiB, UseNumber), and handlers
│   └── chaos/                    # Real ledgerd subprocess SIGKILL supervisor and ground-truth conservation verifier
├── scripts/                      # Local offline verification & PG 14–17 matrix (verify.sh) + SVG plate renderer
└── tests/                        # Holds lifecycle, 64-goroutine deadlock symmetry, tamper detection, HTTP/CLI, and SIGKILL tests
```

## Measured Two `100,000`-Operation `SIGKILL` Chaos Runs (`25` `SIGKILL`s Total)

Two separate `100,000`-operation runs (`25` `SIGKILL`s total) recorded on `go1.24.13 linux/amd64` (`CGO_ENABLED=0`, `16` CPUs) driving a live `ledgerd` child process over loopback HTTP/1.1 keep-alive (`32` concurrent workers across `64` guarded `enforce_non_negative = true` wallets) while killing `ledgerd` mid-flight with `SIGKILL` (`benchmarks/sqlite-100k-sigkill.json` and `benchmarks/postgres-100k-sigkill.json`). Run `./scripts/verify.sh` locally (with optional `--offline`, `--pg-matrix`, `--chaos-sqlite`, and `--chaos-postgres` flags) to reproduce formatting, `go vet`, `CGO_ENABLED=0` static builds, `go test -race -count=1 ./...`, the PostgreSQL `14–17` Docker matrix, and both `100,000`-operation `SIGKILL` chaos suites:

| Metric | SQLite WAL `3.49.1` (`15` `SIGKILL`s) | Live PostgreSQL `17.12` (`10` `SIGKILL`s) |
|---|---|---|
| Total concurrent operations | `100,000` (`23.24 s` / `23,235 ms`) | `100,000` (`414.87 s` / `414,872 ms`, `postgres:17-alpine` synchronous WAL `fsync=on`) |
| Sustained / Peak window throughput | `4,303 ops/s` / `5,364 ops/s` (`2,704–5,364 ops/s` across `20` windows) | `241 ops/s` / `1,486 ops/s` (`32–1,486 ops/s` across `20` windows) |
| Client latency (`p50` / `p95` / `p99`) | `6.3 ms` / `13.4 ms` / `20.8 ms` (`mean 7.4 ms`, `window p50 med 6.2 ms`) | `32.8 ms` / `333.0 ms` / `1,079.7 ms` (`mean 132.5 ms`, `window p50 med 45.8 ms`) |
| Live `SIGKILL` recovery (`median` / `max`) | `15` kills (`7 ms` median / `21 ms` max) | `10` kills (`18 ms` median / `28 ms` max) |
| Recorded operation mix | `83,000` transfers · `8,000` partial captures · `2,500` voids · `2,500` swept TTL · `4,000` `422` | `83,000` transfers · `8,000` partial captures · `2,500` voids · `2,500` swept TTL · `4,000` `422` |
| Idempotent replays (`scheduled` + `recorded mid-SIGKILL`) | `3,341` (`3,334` scheduled + `7` recorded mid-`SIGKILL` replays) | `3,367` (`3,334` scheduled + `33` recorded mid-`SIGKILL` replays) |
| Dropped-socket HTTP retries | `735` | `2,124` |
| Hash-chained journal entries (`head_seq`) | `96,001` (`41c77bfee93a...d2a6`) | `96,001` (`24336e4ff295...09eb`) |
| **Overdrafts / Duplicates / Broken hashes / Drift** | **`0` / `0` / `0` / `0 cents ($0.00)`** | **`0` / `0` / `0` / `0 cents ($0.00)`** |

- **Benchmark counter & reconciliation notes:** `crash_recovery_replays` (`7` on SQLite, `33` on PostgreSQL `17.12`) are properties of those specific recorded runs—counting how many `SIGKILL`s landed inside the microsecond post-commit / pre-response window—rather than deterministic constants (reruns may observe `0`, `1`, or more depending on OS scheduling). `expired_holds_swept: 2,500` is the recorded outcome for the `2,500` short-TTL holds scheduled in each `100,000`-op run, drained at the end of the run (`SweepUntilDrained`). Both artifacts record full `provenance`, per-window latency quartiles (`min`/`p25`/`p50`/`p75`/`p95`/`p99`/`max`/`mean`), `window_p50_median_us`, and exact per-window `count_le_headline_p50` / `count_lt_headline_p50` counts so pooled `p50_latency_us` reconciles directly against window distributions even under bimodal mutex contention or containerized PostgreSQL checkpoint bursts (`pkg/chaos/reconcile.go`).

### Trade-offs & What Did Not Work

- **SQLite deferred `BEGIN` & `:memory:` pool starvation:** Default `database/sql` transactions issue deferred `BEGIN`, failing with `SQLITE_BUSY` when concurrent readers upgrade to writers; `:memory:` with `MaxOpenConns(1)` also deadlocks if a persistent writer connection is pinned. `pkg/ledger/sqlite` uses explicit `BEGIN IMMEDIATE` on a mutex-guarded writer connection and maps `:memory:` to a unique per-store `mode=memory&cache=shared` URI so concurrent readers never block.
- **`pgx` single-resultset wire constraint in `VerifyIntegrity`:** Opening parallel `journal_entries` and `ledger_postings` result sets on one `pgx.Tx` fails on PostgreSQL's wire protocol with `conn busy`. Both stores now stream a single `journal_entries LEFT JOIN ledger_postings ORDER BY seq ASC, leg_index ASC` query in $O(\text{accounts})$ RAM.

## Quickstart & Reproduction

```bash
# 1. Run local formatting, go vet, CGO_ENABLED=0 build, and full -race test suite (add --offline with pre-warmed GOMODCACHE)
./scripts/verify.sh

# 2. Verify live PostgreSQL 14, 15, 16, and 17 Docker containers with -race
./scripts/verify.sh --pg-matrix

# 3. Reproduce the two 100,000-operation SIGKILL chaos suites (SQLite WAL & ephemeral postgres:17-alpine)
./scripts/verify.sh --chaos-sqlite
./scripts/verify.sh --chaos-postgres
```

### Run `ledgerd` locally (`127.0.0.1:8080` loopback by default)

```bash
go run ./cmd/ledgerd --driver sqlite --dsn ./ledger.db --addr 127.0.0.1:8080

curl -sS -X POST http://127.0.0.1:8080/v1/accounts -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_cash","name":"Cash","currency":"USD","normal_side":"debit_normal","enforce_non_negative":false}'

curl -sS -X POST http://127.0.0.1:8080/v1/accounts -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_alice","name":"Alice","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}'

curl -sS -X POST http://127.0.0.1:8080/v1/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"tenant_id":"demo","currency":"USD","legs":[{"account_id":"acct_cash","direction":"debit","amount_minor":10000},{"account_id":"acct_alice","direction":"credit","amount_minor":10000}]}'

go run ./cmd/ledgerctl verify-chain --driver sqlite --dsn ./ledger.db --tenant demo --expect-seq 1
```

## License

MIT — see [LICENSE](LICENSE). Embedded figure typefaces (`Instrument Serif`, `Inter Tight`, `LDE Mono` — subset derived from IBM Plex Mono) in `assets/*.svg` are licensed under the SIL Open Font License 1.1 — see [assets/FONTS.md](assets/FONTS.md).
