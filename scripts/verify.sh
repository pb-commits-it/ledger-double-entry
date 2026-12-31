#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

OFFLINE=0
PG_MATRIX=0
CHAOS_SQLITE=0
CHAOS_POSTGRES=0
STRICT_TREE=0
JSON_OUT=""
GO_TEST_TIMEOUT="${GO_TEST_TIMEOUT:-45m}"
GO_TEST_PARALLEL="${GO_TEST_PARALLEL:-}"

usage() {
	cat <<'EOF'
Usage: ./scripts/verify.sh [options]

Local verification harness for ledger-double-entry.

Options:
  --offline         Enforce GOPROXY=off, GOSUMDB=off, GOTOOLCHAIN=local, GOFLAGS=-mod=readonly, pinned GOMODCACHE, and local Docker images (--pull=never).
  --strict-tree     Run strict top-level public tree allowlist check (LEDGER_STRICT_TREE_ALLOWLIST=1).
  --pg-matrix       Run `go test -race -count=1 ./...` across ephemeral postgres:{14,15,16,17}-alpine containers.
  --chaos-sqlite    Run 100,000-op SQLite WAL v0.2-mix SIGKILL chaos suite (15 kills).
  --chaos-postgres  Run 100,000-op PostgreSQL 17 v0.2-mix SIGKILL chaos suite (10 kills; uses DATABASE_URL or ephemeral container).
  --json-out PATH   Write chaos benchmark JSON artifact to PATH (used with --chaos-sqlite or --chaos-postgres).
  -h, --help        Show this help message.

Default (no flags):
  1. gofmt check
  2. go vet ./...
  3. CGO_ENABLED=0 static build of ./cmd/ledgerd and ./cmd/ledgerctl into a temporary directory
  4. python3 -I -B scripts/render_plates.py --check
  5. CGO_ENABLED=1 go test -race -count=1 -timeout "${GO_TEST_TIMEOUT}" ./... (GO_TEST_TIMEOUT defaults to 45m)
EOF
}

while [[ $# -gt 0 ]]; do
	case "$1" in
	--offline)
		OFFLINE=1
		shift
		;;
	--strict-tree)
		STRICT_TREE=1
		shift
		;;
	--pg-matrix)
		PG_MATRIX=1
		shift
		;;
	--chaos-sqlite)
		CHAOS_SQLITE=1
		shift
		;;
	--chaos-postgres)
		CHAOS_POSTGRES=1
		shift
		;;
	--json-out)
		if [[ $# -lt 2 ]]; then
			echo "ERROR: --json-out requires a path argument" >&2
			exit 2
		fi
		JSON_OUT="$2"
		shift 2
		;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		echo "ERROR: unknown option: $1" >&2
		usage >&2
		exit 2
		;;
	esac
done

if [[ -n "$JSON_OUT" && "$CHAOS_SQLITE" -eq 1 && "$CHAOS_POSTGRES" -eq 1 ]]; then
	echo "ERROR: --json-out cannot be combined with both --chaos-sqlite and --chaos-postgres in one invocation" >&2
	exit 2
fi

CONTAINERS=()
TMP_DIRS=()
PG_CID=""
PG_PORT=""
ACTIVE_PID=""

cleanup() {
	local cid dir labeled_cids
	if [[ -n "$ACTIVE_PID" ]]; then
		if command -v pkill >/dev/null 2>&1; then
			pkill -TERM -P "$ACTIVE_PID" >/dev/null 2>&1 || true
		fi
		kill -TERM "$ACTIVE_PID" >/dev/null 2>&1 || true
		wait "$ACTIVE_PID" >/dev/null 2>&1 || true
		ACTIVE_PID=""
	fi
	if [[ "${#CONTAINERS[@]}" -gt 0 ]]; then
		for cid in "${CONTAINERS[@]}"; do
			if [[ -n "$cid" ]]; then
				docker rm -f -v "$cid" </dev/null >/dev/null 2>&1 || true
			fi
		done
	fi
	if command -v docker >/dev/null 2>&1; then
		labeled_cids="$(docker ps -aq --filter "label=lde-verify=$$" </dev/null 2>/dev/null || true)"
		if [[ -n "$labeled_cids" ]]; then
			while IFS= read -r cid; do
				if [[ -n "$cid" ]]; then
					docker rm -f -v "$cid" </dev/null >/dev/null 2>&1 || true
				fi
			done <<< "$labeled_cids"
		fi
	fi
	if [[ "${#TMP_DIRS[@]}" -gt 0 ]]; then
		for dir in "${TMP_DIRS[@]}"; do
			if [[ -n "$dir" && -d "$dir" ]]; then
				rm -rf "$dir" || true
			fi
		done
	fi
}

on_signal() {
	local sig="$1"
	trap - EXIT INT TERM
	cleanup
	if [[ "$sig" == "INT" ]]; then
		exit 130
	fi
	exit 143
}

trap cleanup EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

require_cmd() {
	local cmd_rc=0
	command -v "$1" >/dev/null 2>&1 || cmd_rc=$?
	if [[ "$cmd_rc" -ne 0 ]]; then
		echo "ERROR: required command '$1' not found on PATH" >&2
		exit 1
	fi
}

require_cmd go
require_cmd gofmt
require_cmd python3

if [[ "$OFFLINE" -eq 1 ]]; then
	export GOPROXY=off
	export GOSUMDB=off
	export GOTOOLCHAIN=local
	export GOFLAGS=-mod=readonly
	if [[ ! -d "$REPO_ROOT/vendor" ]]; then
		GOMODCACHE_DIR="$(go env GOMODCACHE </dev/null)"
		missing=0
		if [[ ! -d "$GOMODCACHE_DIR/github.com/jackc/pgx/v5@v5.7.4" ]]; then
			echo "ERROR: --offline requested but pinned github.com/jackc/pgx/v5@v5.7.4 is missing from GOMODCACHE ($GOMODCACHE_DIR)." >&2
			missing=1
		fi
		if [[ ! -d "$GOMODCACHE_DIR/modernc.org/sqlite@v1.37.0" ]]; then
			echo "ERROR: --offline requested but pinned modernc.org/sqlite@v1.37.0 is missing from GOMODCACHE ($GOMODCACHE_DIR)." >&2
			missing=1
		fi
		if [[ "$missing" -ne 0 ]]; then
			echo "Hint: run 'go mod download && go mod verify' once while online to pre-warm GOMODCACHE before running with --offline." >&2
			exit 1
		fi
	fi
fi

start_ephemeral_postgres() {
	local img="$1"
	local pull_flag=()
	local inspect_rc=0
	PG_CID=""
	PG_PORT=""

	docker image inspect "$img" </dev/null >/dev/null 2>&1 || inspect_rc=$?
	if [[ "$OFFLINE" -eq 1 ]]; then
		if [[ "$inspect_rc" -ne 0 ]]; then
			echo "ERROR: --offline requested but Docker image '$img' is not cached locally." >&2
			exit 1
		fi
		pull_flag=(--pull=never)
	elif [[ "$inspect_rc" -eq 0 ]]; then
		pull_flag=(--pull=never)
	fi

	local cid
	cid="$(docker run -d "${pull_flag[@]+"${pull_flag[@]}"}" \
		--label "lde-verify=$$" \
		-e POSTGRES_PASSWORD=testpassword \
		-e POSTGRES_USER=postgres \
		-e POSTGRES_DB=postgres \
		-p 127.0.0.1::5432 \
		"$img" </dev/null)"
	CONTAINERS+=("$cid")

	local ready=0
	local i
	for ((i = 1; i <= 60; i++)); do
		local ready_rc=0
		docker exec "$cid" pg_isready -h 127.0.0.1 -p 5432 -U postgres -d postgres </dev/null >/dev/null 2>&1 || ready_rc=$?
		if [[ "$ready_rc" -eq 0 ]]; then
			ready=1
			break
		fi
		sleep 0.5
	done
	if [[ "$ready" -ne 1 ]]; then
		echo "ERROR: PostgreSQL container '$img' ($cid) failed to become ready over TCP within 30s" >&2
		docker logs "$cid" </dev/null >&2 || true
		exit 1
	fi

	local port_out first_line host_port
	port_out="$(docker port "$cid" 5432/tcp </dev/null)"
	first_line="${port_out%%$'\n'*}"
	host_port="${first_line##*:}"
	if [[ -z "$host_port" ]]; then
		echo "ERROR: could not determine mapped host port for container $cid" >&2
		exit 1
	fi
	PG_CID="$cid"
	PG_PORT="$host_port"
}

stop_container_now() {
	local cid="$1"
	docker rm -f -v "$cid" </dev/null >/dev/null 2>&1 || true
	local next=()
	local c
	if [[ "${#CONTAINERS[@]}" -gt 0 ]]; then
		for c in "${CONTAINERS[@]}"; do
			if [[ -n "$c" && "$c" != "$cid" ]]; then
				next+=("$c")
			fi
		done
	fi
	if [[ "${#next[@]}" -gt 0 ]]; then
		CONTAINERS=("${next[@]}")
	else
		CONTAINERS=()
	fi
}

run_core_checks() {
	echo "==> Checking gofmt"
	local unformatted
	unformatted="$(gofmt -l . </dev/null)"
	if [[ -n "$unformatted" ]]; then
		echo "ERROR: gofmt found unformatted files:" >&2
		printf '%s\n' "$unformatted" >&2
		exit 1
	fi

	echo "==> Running go vet ./..."
	go vet ./... </dev/null

	echo "==> Building static pure-Go binaries (CGO_ENABLED=0)"
	local tmp_bin
	tmp_bin="$(mktemp -d)"
	TMP_DIRS+=("$tmp_bin")
	CGO_ENABLED=0 go build -o "$tmp_bin/ledgerd" ./cmd/ledgerd </dev/null
	CGO_ENABLED=0 go build -o "$tmp_bin/ledgerctl" ./cmd/ledgerctl </dev/null

	echo "==> Checking SVG engineering plate parity"
	python3 -I -B scripts/render_plates.py --check </dev/null

	local test_flags=(-race -count=1 -timeout "$GO_TEST_TIMEOUT")
	if [[ -n "$GO_TEST_PARALLEL" ]]; then
		test_flags+=(-p "$GO_TEST_PARALLEL" -parallel "$GO_TEST_PARALLEL")
	fi
	echo "==> Running race-detector test suite (CGO_ENABLED=1 go test ${test_flags[*]} ./...)"
	local rc=0
	CGO_ENABLED=1 go test "${test_flags[@]}" ./... </dev/null &
	ACTIVE_PID=$!
	if wait "$ACTIVE_PID"; then
		rc=0
	else
		rc=$?
	fi
	ACTIVE_PID=""
	if [[ "$rc" -ne 0 ]]; then
		exit "$rc"
	fi

	if [[ "$STRICT_TREE" -eq 1 ]]; then
		echo "==> Running strict top-level tree allowlist hygiene test"
		LEDGER_STRICT_TREE_ALLOWLIST=1 CGO_ENABLED=1 go test -race -count=1 ./tests -run TestRepoHygieneTreeAllowlist </dev/null
	fi
}

run_pg_matrix() {
	require_cmd docker
	local info_rc=0
	docker info </dev/null >/dev/null 2>&1 || info_rc=$?
	if [[ "$info_rc" -ne 0 ]]; then
		echo "ERROR: Docker daemon is not reachable for --pg-matrix" >&2
		exit 1
	fi

	local versions=("14" "15" "16" "17")
	local statuses=()
	local overall=0
	local ver img cid port dsn pg_ver_raw pg_ver rc row

	for ver in "${versions[@]}"; do
		img="postgres:${ver}-alpine"
		echo "==> PostgreSQL matrix: starting $img"
		start_ephemeral_postgres "$img"
		cid="$PG_CID"
		port="$PG_PORT"
		dsn="postgres://postgres:testpassword@127.0.0.1:${port}/postgres?sslmode=disable"
		pg_ver_raw="$(docker exec -e PGPASSWORD=testpassword "$cid" psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -tAc 'SHOW server_version;' </dev/null)"
		pg_ver="${pg_ver_raw//[[:space:]]/}"
		local pg_test_flags=(-race -count=1 -timeout "$GO_TEST_TIMEOUT")
		if [[ -n "$GO_TEST_PARALLEL" ]]; then
			pg_test_flags+=(-p "$GO_TEST_PARALLEL" -parallel "$GO_TEST_PARALLEL")
		fi
		echo "==> PostgreSQL ${ver} (${pg_ver}) on 127.0.0.1:${port}: running go test ${pg_test_flags[*]} ./..."
		DATABASE_URL="$dsn" CGO_ENABLED=1 go test "${pg_test_flags[@]}" ./... </dev/null &
		ACTIVE_PID=$!
		if wait "$ACTIVE_PID"; then
			rc=0
		else
			rc=$?
		fi
		ACTIVE_PID=""
		if [[ "$rc" -eq 0 ]]; then
			statuses+=("postgres:${ver}-alpine (${pg_ver})|PASS")
		else
			statuses+=("postgres:${ver}-alpine (${pg_ver})|FAIL")
			overall=1
		fi
		stop_container_now "$cid"
	done

	echo ""
	echo "PostgreSQL Matrix Summary"
	echo "-------------------------"
	for row in "${statuses[@]}"; do
		printf '  %-32s %s\n' "${row%%|*}" "${row##*|}"
	done
	if [[ "$overall" -ne 0 ]]; then
		exit 1
	fi
}

run_chaos_sqlite() {
	echo "==> Running 100,000-op SQLite WAL v0.2-mix SIGKILL chaos benchmark (15 kills)"
	local args=(run ./cmd/ledgerctl chaos-bench --driver sqlite --txns 100000 --workers 32 --sigkill-cycles 15 --v02-mix)
	if [[ -n "$JSON_OUT" ]]; then
		args+=(--json-out "$JSON_OUT")
	fi
	go "${args[@]}" </dev/null
}

run_chaos_postgres() {
	local dsn="${DATABASE_URL:-}"
	local cid=""
	local port=""
	if [[ -z "$dsn" ]]; then
		require_cmd docker
		local info_rc=0
		docker info </dev/null >/dev/null 2>&1 || info_rc=$?
		if [[ "$info_rc" -ne 0 ]]; then
			echo "ERROR: Docker daemon is not reachable and DATABASE_URL is unset for --chaos-postgres" >&2
			exit 1
		fi
		echo "==> Starting ephemeral postgres:17-alpine for 100,000-op v0.2-mix SIGKILL chaos benchmark"
		start_ephemeral_postgres "postgres:17-alpine"
		cid="$PG_CID"
		port="$PG_PORT"
		dsn="postgres://postgres:testpassword@127.0.0.1:${port}/postgres?sslmode=disable"
	fi

	echo "==> Running 100,000-op PostgreSQL v0.2-mix SIGKILL chaos benchmark (10 kills)"
	local args=(run ./cmd/ledgerctl chaos-bench --driver postgres --txns 100000 --workers 32 --sigkill-cycles 10 --v02-mix)
	if [[ -n "$JSON_OUT" ]]; then
		args+=(--json-out "$JSON_OUT")
	fi
	local rc=0
	DATABASE_URL="$dsn" go "${args[@]}" </dev/null &
	ACTIVE_PID=$!
	if wait "$ACTIVE_PID"; then
		rc=0
	else
		rc=$?
	fi
	ACTIVE_PID=""

	if [[ -n "$cid" ]]; then
		stop_container_now "$cid"
	fi
	if [[ "$rc" -ne 0 ]]; then
		exit "$rc"
	fi
}

ONLY_CHAOS=0
if [[ "$PG_MATRIX" -eq 0 && ( "$CHAOS_SQLITE" -eq 1 || "$CHAOS_POSTGRES" -eq 1 ) ]]; then
	ONLY_CHAOS=1
fi

if [[ "$ONLY_CHAOS" -eq 0 ]]; then
	if [[ "$PG_MATRIX" -eq 1 ]]; then
		DATABASE_URL="" run_core_checks
		run_pg_matrix
	else
		run_core_checks
	fi
fi

if [[ "$CHAOS_SQLITE" -eq 1 ]]; then
	run_chaos_sqlite
fi

if [[ "$CHAOS_POSTGRES" -eq 1 ]]; then
	run_chaos_postgres
fi

echo "==> verify.sh completed successfully"
