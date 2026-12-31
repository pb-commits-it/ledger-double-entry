# ledger-double-entry

Double-entry accounting, two-phase authorization holds, exact-rational multi-currency FX conversion, atomic multi-entry batches, scheduled/effective-dated entries, point-in-time trial balances, offline RFC 6962 / RFC 9162 Merkle audit proofs, and a gap-free hash-chained transactional outbox in pure Go (`CGO_ENABLED=0`, `go.mod` `1.24`, zero new external dependencies beyond `pgx/v5` and `modernc.org/sqlite`). SQL schemas target SQLite WAL and PostgreSQL `14+` primitives, verified locally via `./scripts/verify.sh` across PostgreSQL `14–17` and two live `100,000`-operation `SIGKILL` chaos runs (`25` `SIGKILL`s total) on SQLite WAL `3.49.1` and PostgreSQL `17.12`.

> **Scope, Authentication & Failure-Model Boundaries:**
> - **Unauthenticated local loopback engine:** `ledgerd` is a local library and loopback HTTP/JSON daemon (`127.0.0.1` by default, requiring `--allow-non-loopback` to bind elsewhere). It has **no built-in authentication**, and it is **not hardened or benchmarked for direct internet or production exposure**. `tenant_id` is a data-partitioning namespace rather than an authentication or authorization boundary; callers deploying `ledgerd` beyond single-user loopback must place authentication, access control, and TLS termination in front of it.
> - **Process-crash (`SIGKILL`) safety:** "Crash-safe" in this repository means **surviving `SIGKILL` of the `ledgerd` server process** mid-transaction across tested SQLite WAL and PostgreSQL workloads. It **does not claim protection against un-fsynced host power loss, faulty storage firmware, or full-disk I/O errors**.
> - **v0.2 Behavioral & Operational Disclosures:**
>   1. **Level-4 outbox throughput trade-off:** Every write path (including `CreateAccount` and `PlaceHold`) commits a gap-free, hash-chained `outbox_events` record serialized per-tenant at Level 4 (`tenant_outbox_heads FOR UPDATE`). On physical SSD/NVMe with synchronous PostgreSQL WAL (`fsync=on`, `synchronous_commit=on`), serializing every mutation through per-tenant Level-3/Level-4 head locks bounds single-tenant throughput directly by disk `fdatasync` latency and sits below v0.1's NVMe `241 ops/s` under equivalent disk conditions. Both v0.2 `100,000`-op artifacts below were recorded on a tmpfs-backed working directory (`fsync=on`, `synchronous_commit=on` enabled on PostgreSQL `17.12`) to isolate engine behavior from shared host NVMe I/O contention.
>   2. **Caller-asserted FX rates:** `POST /v1/fx/convert` performs exact `math/big.Int` rational arithmetic on caller-supplied `rate_num`/`rate_den` and does **not** fetch, validate, or bound exchange rates against any external market oracle.
>   3. **Effective-date fallback:** Journal entries posted without an explicit `effective_at` timestamp fall back to their monotonic `committed_ns` timestamp in `as_of_effective_at` trial-balance queries.
>   4. **Out-of-band Merkle trust boundary:** Offline `ledgerctl verify-proof` soundness is strictly relative to a **trusted Merkle root obtained out of band** (for example, pinned from `ledgerctl verify-chain`). `verify-proof` fails closed (`exit 3`, `"status":"UNANCHORED"`) unless `--expect-root` (or `--expect-anchor-root` covering `entry.seq <= anchor_seq`, or explicit `--allow-unanchored`) is provided.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/ledger-double-entry-plate-dark.svg">
  <img alt="ledger-double-entry v0.2 engineering plate showing write-path invariants and two 100,000-operation SIGKILL chaos runs (25 SIGKILLs total)" src="assets/ledger-double-entry-plate.svg" width="100%">
</picture>

## Why This Exists & What v0.2 Adds

Most application ledgers fail under concurrency, multi-currency rounding, crash recovery, or downstream event streaming in predictable ways. `ledger-double-entry` enforces strict invariants across both SQLite WAL and PostgreSQL `14+`:

1. **Zero floating-point drift & exact rational FX (`POST /v1/fx/convert`):** Every monetary amount is an `int64` minor unit guarded by `CheckedAddInt64` / `CheckedSubInt64`, and `ledgerd` decodes JSON with `UseNumber()` so fractional or scientific-notation numbers (`12.5`, `1e2`) fail with `400 Bad Request`. Multi-currency conversions compute `Q, R = QuoRem(net_source * rate_num, rate_den)` in `math/big.Int` (`floor`, `ceil`, or banker's `half_even`), debit/credit explicit clearing, fee, and rounding accounts across two consecutive journal entries, commit all conversion terms into hash-verified `"_fx"` metadata plus an immutable `fx_conversions` audit table, and prove exact leg/algebraic bijection during `VerifyIntegrity`.
2. **Two-phase pending holds, atomic batches (`POST /v1/batches`), and scheduled entries (`POST /v1/scheduled`):** Accounts track four non-negative buckets (`posted_debits`, `posted_credits`, `pending_debits`, `pending_credits`) with `Available = PostedNormal - PendingOutflow` (pending inflows are never spendable prior to capture). `PostBatch` executes `1..100` balanced entries all-or-nothing under one canonical account lock set, enforcing non-negative guards after each entry. `ScheduleEntry`, `MaterializeScheduledEntries` (wall-clock clamped), and `CancelScheduledEntry` manage durable future-dated entries, while optional `effective_at` timestamps are committed into hash-verified `"_effective_at"` metadata and an append-only `journal_entry_effective_dates` table protected by a tamper-evident schema watermark bound to the hash-chained outbox.
3. **Global deadlock-free 4-level lock hierarchy (`COLLATE "C"`):** Every write transaction locks strictly in ascending order:
   - **Level 1:** `accounts` (`ORDER BY account_id COLLATE "C" ASC FOR UPDATE`), followed immediately by post-lock `idempotency_keys` recheck under `READ COMMITTED`
   - **Level 2:** `holds` or `scheduled_entries` (`FOR UPDATE`)
   - **Level 3:** `tenant_heads` (`FOR UPDATE`)
   - **Level 4:** `tenant_outbox_heads` (`FOR UPDATE`)
   PostgreSQL transactions transparently retry `SQLSTATE 40001` (`serialization_failure`) and `40P01` (`deadlock_detected`) with clean per-attempt state resets.
4. **Post-commit / pre-response `SIGKILL` idempotency:** All eight journal/hold/FX/batch/schedule write routes — `POST /v1/transfers`, `POST /v1/holds`, `POST /v1/holds/{id}/capture`, `POST /v1/holds/{id}/void`, `POST /v1/fx/convert`, `POST /v1/batches`, `POST /v1/scheduled`, and `POST /v1/scheduled/{id}/cancel` — require the `Idempotency-Key` HTTP header committed atomically inside the write transaction (`201 Created` on commit, `200 OK` + `X-Idempotent-Replay: true` on exact replay, `409 Conflict` on payload mutation). The four non-header mutation routes use explicit deterministic semantics:
   - `POST /v1/accounts`: enforces `(tenant_id, account_id)` uniqueness (`409 Conflict` on duplicate).
   - `POST /v1/holds/sweep`: sweeps tenant holds expired as of server wall-clock UTC using deterministic internal keys (`_sys_sweep:<hold_id>`).
   - `POST /v1/scheduled/materialize`: materializes due pending schedules as of server wall-clock UTC using deterministic internal keys (`_sys_sched:<schedule_id>`).
   - `POST /v1/outbox/ack`: atomically advances a consumer checkpoint monotonically (`GREATEST`/`MAX`, returning `422` if `ack_seq > head_event_seq`).
5. **Loopback CSRF protection & closed-enum metrics (`/metrics`, `/v1/metrics`):** `ledgerd` binds `127.0.0.1` by default, rejects non-loopback `Host` headers and cross-origin `Origin` / `Sec-Fetch-Site: cross-site` requests with `403` **outside** HTTP metrics middleware (incrementing only `ledgerd_guard_rejections_total{reason}`), requires `Content-Type: application/json` (`415`) on all `POST` routes, and exposes lock-free, compile-time-bounded Prometheus `0.0.4` (`GET /metrics`) and JSON (`GET /v1/metrics`) metrics where arbitrary HTTP methods normalize into `OTHER` and unknown paths into `unmatched`.
6. **Point-in-time trial balances, RFC 6962 / RFC 9162 Merkle audit proofs & gap-free hash-chained outbox:**
   - `GET /v1/audit/trial-balance` computes consistent MVCC snapshots at `head`, `as_of_seq`, monotonic `as_of_committed_at`, or `as_of_effective_at`.
   - `GET /v1/audit/verify` and `ledgerctl verify-chain` stream-verify journal entries, FX proofs, effective-date bijection, outbox hash-chain contiguity, and a streaming $O(\log N)$ RFC 6962 `merkle_root`.
   - `GET /v1/audit/proof` and `ledgerctl export-proof` / `verify-proof` export and offline-verify domain-separated SHA-256 Merkle inclusion and consistency proofs (`0x00` leaves, `0x01` internal nodes, strict RFC 9162 §§2.1.3.2 & 2.1.4.2 path/length derivation, `jq`-safe metadata verification).
   - `GET /v1/outbox` and `POST /v1/outbox/ack` expose a gap-free hash-chained event feed covering all 12 ledger mutation event types with monotonic consumer checkpoints.

## Architecture & Repository Layout

```text
ledger-double-entry/
├── api/openapi.yaml              # OpenAPI 3.1.0 HTTP/JSON specification (version 1.1.0, 20 routes)
├── assets/                       # Light & dark engineering plates (DWG LDE-01 REV E) + SIL OFL 1.1 notices
├── benchmarks/                   # Recorded v0.2 100,000-op SIGKILL chaos artifacts (SQLite WAL & PG 17.12)
├── cmd/
│   ├── ledgerd/main.go           # Loopback-first (127.0.0.1) HTTP/JSON daemon (--log-format text|json)
│   └── ledgerctl/                # CLI: migrate | verify-chain | trial-balance | export-proof | verify-proof | outbox | scheduled | chaos-bench | version
├── pkg/
│   ├── ledger/                   # Engine contracts, FX math, batch/schedule, RFC 9162 Merkle verifier, outbox, streaming auditor
│   │   ├── sqlite/               # Pure-Go modernc.org/sqlite WAL store (BEGIN IMMEDIATE + append-only triggers)
│   │   └── postgres/             # pgx/v5 PostgreSQL store (14+ SQL primitives; verified on PG 14–17)
│   ├── httpapi/                  # Loopback Host/CSRF guards, strict JSON codec, single-table router, bounded Prometheus/JSON metrics
│   └── chaos/                    # Real ledgerd subprocess SIGKILL supervisor, v0.2 mix, outbox & anchored Merkle verifier
├── scripts/                      # Offline verification & PG 14–17 matrix (verify.sh) + deterministic SVG plate renderer
└── tests/                        # FX, batch/schedule, point-in-time/Merkle, outbox, v0.1 upgrade, OpenAPI parity, holds, deadlock, tamper, SIGKILL & hygiene tests
```

## Measured Two `100,000`-Operation v0.2 `SIGKILL` Chaos Runs (`25` `SIGKILL`s Total)

Two separate `100,000`-operation `--v02-mix` runs (`25` `SIGKILL`s total) recorded on `go1.24.13 linux/amd64` (`CGO_ENABLED=0`, `16` CPUs) driving a live `ledgerd` child process over loopback HTTP/1.1 keep-alive (`32` concurrent workers across `64` guarded `USD` + `64` guarded `EUR` wallets) while killing `ledgerd` mid-flight with `SIGKILL` (`benchmarks/sqlite-100k-sigkill.json` and `benchmarks/postgres-100k-sigkill.json`). Both runs executed on a tmpfs-backed working directory (`SQLite WAL` with `PRAGMA synchronous = NORMAL`; `PostgreSQL 17.12` with `fsync=on`, `synchronous_commit=on`; see Level-4 outbox NVMe trade-off disclosure above):

| Metric | SQLite WAL `3.49.1` (`15` `SIGKILL`s) | Live PostgreSQL `17.12` (`10` `SIGKILL`s) |
|---|---|---|
| Total concurrent operations (`--v02-mix`) | `100,000` (`60.08 s` / `60,082 ms`) | `100,000` (`159.64 s` / `159,641 ms`, `fsync=on`, `synchronous_commit=on`) |
| Sustained / Peak window throughput | `1,664 ops/s` / `3,109 ops/s` (`654–3,109 ops/s` across `20` windows) | `626 ops/s` / `1,299 ops/s` (`244–1,299 ops/s` across `20` windows) |
| Client latency (`p50` / `p95` / `p99`) | `13.2 ms` / `50.0 ms` / `93.7 ms` (`mean 19.2 ms`, `window p50 med 12.1 ms`) | `27.2 ms` / `185.4 ms` / `368.1 ms` (`mean 50.9 ms`, `window p50 med 23.7 ms`) |
| Live `SIGKILL` recovery (`median` / `max`) | `15` kills (`12 ms` median / `19 ms` max) | `10` kills (`25 ms` median / `124 ms` max) |
| Recorded v0.2 operation mix | `79,666` transfers · `7,334` captures · `2,500` voids · `2,500` swept TTL · `2,000` FX (`4,000` entries) · `2,000` batches (`4,000` entries) · `4,000` `422` | `79,666` transfers · `7,334` captures · `2,500` voids · `2,500` swept TTL · `2,000` FX (`4,000` entries) · `2,000` batches (`4,000` entries) · `4,000` `422` |
| Idempotent replays (`scheduled` + `recorded mid-SIGKILL`) | `3,337` (`3,334` scheduled + `3` recorded mid-`SIGKILL` replays) | `3,334` (`3,334` scheduled + `0` recorded mid-`SIGKILL` replays) |
| Dropped-socket HTTP retries | `989` | `1,794` |
| Hash-chained journal entries (`head_seq`) | `100,002` (`daab30bcff...41e7`) | `100,002` (`4e06a2d7a9...1656`) |
| Hash-chained outbox events (`outbox_gaps`) | `108,470` (`0` gaps) | `108,470` (`0` gaps) |
| Offline anchored Merkle proofs verified | `3 / 3` (`seq=1`, `seq=50001`, `seq=100002` anchored at `50001`) | `3 / 3` (`seq=1`, `seq=50001`, `seq=100002` anchored at `50001`) |
| **Overdrafts / Duplicates / Broken hashes / Drift** | **`0` / `0` / `0` / `0 cents ($0.00)`** | **`0` / `0` / `0` / `0 cents ($0.00)`** |

- **Benchmark counter & reconciliation notes:** `crash_recovery_replays` (`3` on SQLite, `0` on PostgreSQL `17.12`) count how many `SIGKILL`s landed inside the microsecond post-commit / pre-response window on those recorded runs rather than deterministic constants. `expired_holds_swept: 2,500` is drained cleanly at run end (`SweepUntilDrained`). Both JSON artifacts record clean `provenance` (`git_dirty: false`, exact `code_git_sha`), `seed_entries: 2` (`USD` + `EUR`), per-window latency quartiles, `window_p50_median_us`, and exact per-window `count_le_headline_p50` / `count_lt_headline_p50` proofs reconciled by `pkg/chaos/reconcile.go`.

### Trade-offs & What Did Not Work

- **SQLite deferred `BEGIN` & `:memory:` pool starvation:** Default `database/sql` transactions issue deferred `BEGIN`, failing with `SQLITE_BUSY` when concurrent readers upgrade to writers; `:memory:` with `MaxOpenConns(1)` also deadlocks if a persistent writer connection is pinned. `pkg/ledger/sqlite` uses explicit `BEGIN IMMEDIATE` on a mutex-guarded writer connection and maps `:memory:` to a unique per-store `mode=memory&cache=shared` URI so concurrent readers never block.
- **`pgx` single-resultset wire constraint:** Opening parallel result sets on one `pgx.Tx` fails on PostgreSQL's wire protocol with `conn busy`. `VerifyIntegrity`, `GetTrialBalanceAt`, and `ExportAuditProof` stream single `LEFT JOIN` queries and close every result set before opening the next.
- **SQLite upsert syntax on `INSERT ... SELECT`:** SQLite's parser treats `ON CONFLICT` after `INSERT INTO ... SELECT ... FROM tbl` ambiguously (`near "DO": syntax error`); v0.2 migration backfills on SQLite use `INSERT OR IGNORE INTO ... SELECT ...` while PostgreSQL uses `ON CONFLICT (tenant_id) DO NOTHING`.

## Quickstart & Reproduction

```bash
# 1. Run local formatting, go vet, CGO_ENABLED=0 build, SVG plate parity check, and full -race test suite
./scripts/verify.sh --strict-tree

# 2. Enforce strictly offline mode (requires pre-warmed pinned GOMODCACHE) and test PG 14, 15, 16, and 17 containers
./scripts/verify.sh --offline --pg-matrix --strict-tree

# 3. Reproduce the two 100,000-operation v0.2 SIGKILL chaos suites (SQLite WAL & ephemeral postgres:17-alpine)
./scripts/verify.sh --chaos-sqlite
./scripts/verify.sh --chaos-postgres
```

### Run `ledgerd` locally (`127.0.0.1:8080` loopback by default)

```bash
go run ./cmd/ledgerd --driver sqlite --dsn ./ledger.db --addr 127.0.0.1:8080 --log-format json

# Create USD & EUR accounts (no Idempotency-Key header; uniqueness enforced on tenant_id + account_id)
curl -sS -X POST http://127.0.0.1:8080/v1/accounts -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_cash","name":"Cash","currency":"USD","normal_side":"debit_normal","enforce_non_negative":false}'
curl -sS -X POST http://127.0.0.1:8080/v1/accounts -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","account_id":"acct_alice","name":"Alice","currency":"USD","normal_side":"credit_normal","enforce_non_negative":true}'

# Post an effective-dated transfer (Idempotency-Key header required)
curl -sS -X POST http://127.0.0.1:8080/v1/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"tenant_id":"demo","currency":"USD","effective_at":"2026-06-01T00:00:00Z","legs":[{"account_id":"acct_cash","direction":"debit","amount_minor":10000},{"account_id":"acct_alice","direction":"credit","amount_minor":10000}]}'

# Scrape bounded-cardinality Prometheus or JSON metrics
curl -sS http://127.0.0.1:8080/metrics | head -n 20
curl -sS http://127.0.0.1:8080/v1/metrics

# Verify chain & pin the out-of-band Merkle root, export a proof, and verify 100% offline (zero DB access)
ROOT="$(go run ./cmd/ledgerctl verify-chain --driver sqlite --dsn ./ledger.db --tenant demo | python3 -c 'import json,sys; print(json.load(sys.stdin)["merkle_root"])')"
go run ./cmd/ledgerctl export-proof --driver sqlite --dsn ./ledger.db --tenant demo --seq 1 --out /tmp/proof.json
go run ./cmd/ledgerctl verify-proof --file /tmp/proof.json --expect-root "$ROOT"

# Point-in-time trial balance, outbox feed, scheduled materialization, and CLI version
go run ./cmd/ledgerctl trial-balance --driver sqlite --dsn ./ledger.db --tenant demo --as-of-seq 1 --format table
go run ./cmd/ledgerctl outbox read --driver sqlite --dsn ./ledger.db --tenant demo --format table
go run ./cmd/ledgerctl outbox ack --driver sqlite --dsn ./ledger.db --tenant demo --consumer worker-1 --ack-seq 1
go run ./cmd/ledgerctl scheduled materialize --driver sqlite --dsn ./ledger.db --tenant demo
go run ./cmd/ledgerctl version
```

## License

MIT — see [LICENSE](LICENSE). Embedded figure typefaces (`Instrument Serif`, `Inter Tight`, `LDE Mono` — subset derived from IBM Plex Mono) in `assets/*.svg` are licensed under the SIL Open Font License 1.1 — see [assets/FONTS.md](assets/FONTS.md).
