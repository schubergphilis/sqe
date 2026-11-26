#!/usr/bin/env bash
set -euo pipefail

# Run all benchmarks against the lightweight test stack.
#
# For each benchmark: generate SF1 data → load into SQE → run queries.
# Uses the same Polaris + RustFS stack as integration-test.sh.
#
# The `bank` benchmark loads differently: no staging parquet and no CTAS
# through the engine — sqe-bench writes partition-aligned parquet straight
# to the warehouse and commits one snapshot per trading day via the
# Iceberg REST API (`--sink iceberg`; openspec bank-benchmark-iceberg-gen).
# BENCH_DATA_SOURCE does not apply to it. Scale maps to 12 trading days of
# 2M rows/day at SF1.
#
# Usage:
#   ./scripts/benchmark-test.sh                    # run all benchmarks
#   ./scripts/benchmark-test.sh tpch               # run only TPC-H
#   ./scripts/benchmark-test.sh tpch ssb           # run TPC-H and SSB
#   BENCH_SCALE=0.01 ./scripts/benchmark-test.sh   # use SF0.01 (faster)
#   BENCH_PROTOCOL=trino ./scripts/benchmark-test.sh  # use Trino HTTP
#   PROFILE=dev-release ./scripts/benchmark-test.sh  # release opt-level without LTO,
#                                                  # incremental — fast rebuilds while
#                                                  # iterating, representative query perf
#   PROFILE=debug ./scripts/benchmark-test.sh      # unoptimized build + target/debug/
#                                                  # binaries (default: release)
#   ./scripts/benchmark-test.sh --compare-trino tpch  # compare SQE vs Trino output
#   ./scripts/benchmark-test.sh --compare-trino       # compare all benchmarks
#   BENCH_BLOOM_FILTER=1 ./scripts/benchmark-test.sh --compare-trino tpch  # bloom A/B
#   BENCH_TABLE_FORMAT=hive ./scripts/benchmark-test.sh tpch  # Hive external tables
#                                                  # (tpch/ssb/tpcds/clickbench only)
#
# External data source (skip the generate step, load pre-published parquet
# straight from an S3 bucket — see benchmark-publish-data.sh):
#   BENCH_DATA_SOURCE=s3://sqe-benchmark \
#   BENCH_S3_ENDPOINT=https://s3.example.com \
#   BENCH_S3_PROFILE=storagegrid \
#   BENCH_SCALE=0.1 ./scripts/benchmark-test.sh tpch
#
# External warehouse (Iceberg tables on an external S3 endpoint instead of
# RustFS; with --compare-trino both engines then read the same endpoint).
# Convention: sqe-benchmark holds the generated source data, sqe-testlake
# is the Polaris-connected warehouse:
#   BENCH_WAREHOUSE=external \
#   BENCH_WAREHOUSE_LOCATION=s3://sqe-testlake \
#   BENCH_DATA_SOURCE=s3://sqe-benchmark \
#   BENCH_S3_ENDPOINT=https://s3.example.com \
#   BENCH_S3_PROFILE=storagegrid \
#   BENCH_SCALE=1 ./scripts/benchmark-test.sh --compare-trino tpch ssb

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.test.yml"

# ── Configuration ─────────────────────────────────────────────
BENCH_SCALE="${BENCH_SCALE:-1}"

# ── Host-sized defaults ───────────────────────────────────────
# tests/sqe-test.toml is written for a large workstation. On a smaller or
# Linux box, four of its assumptions break an SF100 sweep. Each default below
# only applies when the operator has not set the variable.
#
# 1. Open files. A spilling sort keeps every run file open; TPC-H SF100 q07
#    wrote 834 of them, past the 1024 soft limit most Linux logins start
#    with (EMFILE, "Too many open files"). Raise the soft limit to the hard
#    limit, capped at 65536.
NOFILE_HARD=$(ulimit -Hn 2>/dev/null || echo 1024)
[ "$NOFILE_HARD" = "unlimited" ] && NOFILE_HARD=65536
[ "$NOFILE_HARD" -gt 65536 ] 2>/dev/null && NOFILE_HARD=65536
if [ "$(ulimit -Sn)" != "unlimited" ] && [ "$(ulimit -Sn)" -lt "$NOFILE_HARD" ] 2>/dev/null; then
    ulimit -Sn "$NOFILE_HARD" 2>/dev/null || true
fi
# 2. Query timeout. TPC-H files carry `-- timeout: 60s`, sized for SF1-SF10;
#    at SF100 q18 and q21 need 60-110s. BENCH_QUERY_TIMEOUT_SECS overrides
#    every per-file header (crates/sqe-bench/src/execute.rs).
if [ -z "${BENCH_QUERY_TIMEOUT_SECS:-}" ] && [ "${BENCH_SCALE%%.*}" -ge 100 ] 2>/dev/null; then
    export BENCH_QUERY_TIMEOUT_SECS=600
fi
# 3. Memory ceiling. The config's 64GB is a ceiling the pool trusts; on a
#    31 GB box a query can grow past physical RAM before the pool refuses
#    it, and the kernel OOM-kills the coordinator instead of letting spill
#    or the sort-merge fallback kick in. Use
#    75% of physical RAM when that is smaller.
if [ -z "${SQE_MEMORY_LIMIT:-}" ] && [ -z "${SQE_COORDINATOR__MEMORY_LIMIT:-}" ]; then
    MEM_BYTES=""
    if [ -r /proc/meminfo ]; then
        MEM_BYTES=$(awk '/^MemTotal:/ {print $2 * 1024}' /proc/meminfo)
    elif command -v sysctl >/dev/null 2>&1; then
        MEM_BYTES=$(sysctl -n hw.memsize 2>/dev/null || true)
    fi
    if [ -n "$MEM_BYTES" ]; then
        MEM_LIMIT_GB=$(awk -v b="$MEM_BYTES" 'BEGIN { printf "%d", b * 0.75 / 1073741824 }')
        if [ "$MEM_LIMIT_GB" -ge 1 ] && [ "$MEM_LIMIT_GB" -lt 64 ]; then
            export SQE_MEMORY_LIMIT="${MEM_LIMIT_GB}GB"
        fi
    fi
fi
# 4. Spill directory. The config spills to /tmp, which is a RAM-backed tmpfs
#    on many Linux hosts: spilling there competes with the memory it is
#    meant to relieve (q09 alone spills ~49 GB at SF100). Spill under TMPDIR
#    when it points outside /tmp, else under the repo's target/.
if [ -z "${SQE_COORDINATOR__SPILL_DIR:-}" ]; then
    TMP_FS=$(findmnt -n -o FSTYPE /tmp 2>/dev/null || stat -f -c %T /tmp 2>/dev/null || true)
    if [ "$TMP_FS" = "tmpfs" ]; then
        case "${TMPDIR:-/tmp}" in
            /tmp|/tmp/*) SPILL_BASE="$ROOT_DIR/target" ;;
            *) SPILL_BASE="${TMPDIR%/}" ;;
        esac
        export SQE_COORDINATOR__SPILL_DIR="$SPILL_BASE/sqe-bench-spill"
    fi
fi
echo "Host defaults: nofile=$(ulimit -Sn) timeout=${BENCH_QUERY_TIMEOUT_SECS:-per-file} memory_limit=${SQE_MEMORY_LIMIT:-${SQE_COORDINATOR__MEMORY_LIMIT:-config}} spill_dir=${SQE_COORDINATOR__SPILL_DIR:-config}"
BENCH_PROTOCOL="${BENCH_PROTOCOL:-flight}"
BENCH_DATA_DIR="${BENCH_DATA_DIR:-/tmp/sqe-bench-data}"
BENCH_HOST="localhost"
BENCH_PORT_FLIGHT="60051"
BENCH_PORT_TRINO="18080"

# Bloom-filter A/B lever. When set to a truthy value, the load step passes
# `--bloom-filter`, which writes Parquet bloom filters on TPC-H/SSB join-key
# columns (via the `write.parquet.bloom-filter-columns` table property) into
# the actual queried Iceberg data files. Off by default so baselines stay
# comparable. Generate once, then load twice (off vs on) for a clean A/B on
# identical data. Note: DataFusion consults bloom footers only for literal
# equality predicates; TPC-H/SSB join keys are hash-join runtime filters, so
# a null/negative delta at SF1 is an expected finding, not a failure.
BENCH_BLOOM_FILTER="${BENCH_BLOOM_FILTER:-}"
# Puffin NDV A/B lever. When truthy, the load step passes `--puffin-stats`
# (tables get `write.puffin.stats = 'true'`, so every load commit also writes
# a Puffin theta-sketch sidecar) AND the coordinator is started with
# `SQE_QUERY__PUFFIN_STATISTICS=true`, which registers the distinct-count
# request rule. Off by default. See BENCH_STATS_REGISTRY below.
BENCH_PUFFIN_STATS="${BENCH_PUFFIN_STATS:-}"
case "$(printf '%s' "$BENCH_PUFFIN_STATS" | tr '[:upper:]' '[:lower:]')" in
    ""|0|false|no|off) BENCH_PUFFIN_STATS="" ;;
    *) BENCH_PUFFIN_STATS=1; export SQE_QUERY__PUFFIN_STATISTICS=true ;;
esac
# Second, independent arm: DataFusion's statistics registry
# (`query.statistics_registry`). Truthy starts the coordinator with
# `SQE_QUERY__STATISTICS_REGISTRY=true`; combine with BENCH_PUFFIN_STATS=1
# for the "NDV through the registry" arm.
BENCH_STATS_REGISTRY="${BENCH_STATS_REGISTRY:-}"
case "$(printf '%s' "$BENCH_STATS_REGISTRY" | tr '[:upper:]' '[:lower:]')" in
    ""|0|false|no|off) BENCH_STATS_REGISTRY="" ;;
    *) BENCH_STATS_REGISTRY=1; export SQE_QUERY__STATISTICS_REGISTRY=true ;;
esac

# Trino comparison mode: start a Trino container and validate results against it
COMPARE_TRINO="${COMPARE_TRINO:-}"
TRINO_PORT="${TRINO_PORT:-38080}"
TRINO_IMAGE="${TRINO_IMAGE:-trinodb/trino:481}"
# Optional container memory cap (e.g. TRINO_MEMORY=12g). The image sizes
# the JVM heap at 80% of container memory; without a cap that is 80% of
# the HOST's RAM — on a shared box that starves the coordinator and the
# comparison. Leave empty for the previous unbounded behavior.
TRINO_MEMORY="${TRINO_MEMORY:-}"

# S3 credentials (match test stack)
S3_ACCESS_KEY="${S3_ACCESS_KEY:-s3admin}"
S3_SECRET_KEY="${S3_SECRET_KEY:-s3adminpw}"
S3_ENDPOINT="${S3_ENDPOINT:-http://localhost:19000}"
S3_REGION="${S3_REGION:-us-east-1}"

# Auth credentials (match test stack)
SQE_USERNAME="${SQE_USERNAME:-root}"
SQE_PASSWORD="${SQE_PASSWORD:-}"

# ── External data source (optional) ──────────────────────────
# BENCH_DATA_SOURCE=s3://<bucket> reads pre-published parquet from an S3
# bucket instead of generating locally (see benchmark-publish-data.sh).
# The generate step is skipped and the load's read_parquet() call gets the
# bucket's credentials inline. The warehouse (where the Iceberg tables are
# written) is unaffected — it stays on the test stack's RustFS.
#
# BENCH_DATA_SOURCE=attach skips generate AND load for the read-only suites
# tpch/ssb/tpcds/clickbench: a preloaded "golden" Iceberg catalog is ATTACHed
# once (scripts/benchmark-attach-golden.sh) and every `sqe-bench test` call
# is qualified with `--catalog golden` instead. tpcc/tpce (write workloads)
# still generate+load normally even in attach mode. bank IS published to
# golden by benchmark-publish-iceberg.sh, but attach mode does not (yet)
# query it from there, so it still generate+loads too. tpcbb is deliberately
# NOT published (it shares tpcds's namespace but needs its own
# web_clickstreams/product_reviews tables -- see crates/sqe-bench/src/
# generate/tpcbb.rs), so it also still generate+loads, same as bank/tpcc/
# tpce -- see is_attach_read_only() below and scripts/
# benchmark-publish-iceberg.sh's ALL_READ_SUITES / tpcbb skip.
#   BENCH_GOLDEN_POLARIS_URL=http://localhost:18181/api/catalog \
#   BENCH_GOLDEN_WAREHOUSE=quickstart_catalog BENCH_GOLDEN_TOKEN=<bearer> \
#   BENCH_S3_ENDPOINT=http://localhost:19000 \
#   BENCH_GOLDEN_S3_ACCESS_KEY=... BENCH_GOLDEN_S3_SECRET_KEY=... \
#   BENCH_DATA_SOURCE=attach BENCH_SCALE=0.01 ./scripts/benchmark-test.sh tpch
BENCH_DATA_SOURCE="${BENCH_DATA_SOURCE:-generate}"
BENCH_S3_PROFILE="${BENCH_S3_PROFILE:-default}"
BENCH_S3_ENDPOINT="${BENCH_S3_ENDPOINT:-}"
BENCH_S3_REGION="${BENCH_S3_REGION:-us-east-1}"

# BENCH_TABLE_FORMAT=hive loads the read-only suites as Hive external tables
# (Hive CTAS, Parquet, sorted like the Iceberg load but unpartitioned) under
# a hive_external root on the test stack's RustFS, and queries them through
# that root. Hive DROP TABLE never deletes data, so each suite's prefix is
# emptied before its load.
#   BENCH_TABLE_FORMAT=hive BENCH_SCALE=1 ./scripts/benchmark-test.sh tpch ssb
BENCH_TABLE_FORMAT="${BENCH_TABLE_FORMAT:-iceberg}"
BENCH_HIVE_LOCATION="${BENCH_HIVE_LOCATION:-s3://warehouse/_hive_bench}"
HIVE_ROOT="hive"

ATTACH_READ_ONLY_SUITES=(tpch ssb tpcds clickbench)
is_attach_read_only() {
    local b
    for b in "${ATTACH_READ_ONLY_SUITES[@]}"; do
        [ "$b" = "$1" ] && return 0
    done
    return 1
}

# Suites generated straight into Iceberg (`sqe-bench generate --sink
# iceberg`), with the same partitioning, sort order and blooms as `load`
# (SSB and TPC-DS facts come out of their generators in date order), so no
# staged Parquet lands on disk. TPC-BB writes its own two tables into the
# TPC-DS namespace it joins against.
# BENCH_LOAD_MODE=load forces generate + load for every suite (A/B, or a
# fallback). Pre-published data, attach mode, Hive tables and the
# bloom/Puffin levers are `load` features, so any of them keeps a suite on
# the load path.
BENCH_LOAD_MODE="${BENCH_LOAD_MODE:-direct}"
case "$BENCH_LOAD_MODE" in
    direct|load) ;;
    *) echo "ERROR: BENCH_LOAD_MODE must be 'direct' or 'load', got: '$BENCH_LOAD_MODE'" >&2; exit 1 ;;
esac
DIRECT_SINK_SUITES=(tpch ssb tpcds tpcbb tpcc tpce clickbench)
uses_direct_sink() {
    [ "$BENCH_LOAD_MODE" = "direct" ] || return 1
    [ -z "$EXTERNAL_DATA" ] || return 1
    [ "$BENCH_TABLE_FORMAT" = "iceberg" ] || return 1
    [ -z "$BENCH_PUFFIN_STATS" ] || return 1
    case "$(printf '%s' "$BENCH_BLOOM_FILTER" | tr '[:upper:]' '[:lower:]')" in
        ""|0|false|no|off) ;;
        *) return 1 ;;
    esac
    if [ -n "$ATTACH_MODE" ] && is_attach_read_only "$1"; then return 1; fi
    local b
    for b in "${DIRECT_SINK_SUITES[@]}"; do
        [ "$b" = "$1" ] && return 0
    done
    return 1
}

# Generate <suite> straight into Iceberg namespace <ns>; any further
# arguments go to `sqe-bench generate`. Writes to the WAREHOUSE endpoint
# (where the Iceberg tables live), not the staging-data endpoint. `--clean`
# drops and recreates the suite's tables, so a retry is idempotent.
direct_generate() {
    local suite=$1 ns=$2
    shift 2
    local ep=$S3_ENDPOINT ak=$S3_ACCESS_KEY sk=$S3_SECRET_KEY rg=$S3_REGION
    if [ "$BENCH_WAREHOUSE" = "external" ]; then
        ep=$BENCH_S3_ENDPOINT ak=$WH_S3_ACCESS_KEY sk=$WH_S3_SECRET_KEY rg=$BENCH_S3_REGION
    fi
    AWS_SECRET_ACCESS_KEY="$sk" "$BENCH_BIN" generate "$suite" \
        --sink iceberg \
        "$@" \
        --namespace "$ns" \
        --catalog-uri "http://localhost:18181/api/catalog" \
        --warehouse test_warehouse \
        --client-id root \
        --client-secret s3cr3t \
        --scope 'PRINCIPAL_ROLE:ALL' \
        --s3-endpoint "$ep" \
        --s3-access-key "$ak" \
        --s3-region "$rg" \
        --s3-path-style \
        --clean 2>&1
}

EXTERNAL_DATA=""
ATTACH_MODE=""
case "$BENCH_DATA_SOURCE" in
    s3://*) EXTERNAL_DATA=1 ;;
    generate) ;;
    attach) ATTACH_MODE=1 ;;
    *)
        echo "ERROR: BENCH_DATA_SOURCE must be 'generate', 'attach', or an s3:// URL, got: '$BENCH_DATA_SOURCE'" >&2
        exit 1
        ;;
esac

if [ -n "$EXTERNAL_DATA" ]; then
    if [ -z "$BENCH_S3_ENDPOINT" ]; then
        echo "ERROR: BENCH_S3_ENDPOINT is required with BENCH_DATA_SOURCE=$BENCH_DATA_SOURCE" >&2
        exit 1
    fi
    DATA_PATH="$BENCH_DATA_SOURCE"
    DATA_S3_ACCESS_KEY="${DATA_S3_ACCESS_KEY:-$(aws configure get aws_access_key_id --profile "$BENCH_S3_PROFILE")}"
    DATA_S3_SECRET_KEY="${DATA_S3_SECRET_KEY:-$(aws configure get aws_secret_access_key --profile "$BENCH_S3_PROFILE")}"
    DATA_S3_ENDPOINT="$BENCH_S3_ENDPOINT"
    DATA_S3_REGION="$BENCH_S3_REGION"
    if [ -z "$DATA_S3_ACCESS_KEY" ] || [ -z "$DATA_S3_SECRET_KEY" ]; then
        echo "ERROR: could not resolve S3 credentials from profile '$BENCH_S3_PROFILE'" >&2
        exit 1
    fi
else
    DATA_PATH="$BENCH_DATA_DIR"
    DATA_S3_ACCESS_KEY="$S3_ACCESS_KEY"
    DATA_S3_SECRET_KEY="$S3_SECRET_KEY"
    DATA_S3_ENDPOINT="$S3_ENDPOINT"
    DATA_S3_REGION="$S3_REGION"
fi

# ── External warehouse (optional) ────────────────────────────
# BENCH_WAREHOUSE=external puts the Iceberg WAREHOUSE (where the loaded
# tables live) on an external S3 endpoint instead of RustFS: Polaris is
# recreated with matching credentials, the catalog's storage config
# points at the endpoint, SQE's [storage] block is rewritten in the temp
# config, and the Trino comparison container reads the same endpoint —
# both engines then fetch over the identical network path.
#   BENCH_WAREHOUSE=external \
#   BENCH_WAREHOUSE_LOCATION=s3://sqe-testlake/warehouse \
#   BENCH_S3_ENDPOINT=https://s3.example.com BENCH_S3_PROFILE=... \
#   ./scripts/benchmark-test.sh --compare-trino tpch
BENCH_WAREHOUSE="${BENCH_WAREHOUSE:-local}"
BENCH_WAREHOUSE_LOCATION="${BENCH_WAREHOUSE_LOCATION:-}"

case "$BENCH_WAREHOUSE" in
    local|external) ;;
    *)
        echo "ERROR: BENCH_WAREHOUSE must be 'local' or 'external', got: '$BENCH_WAREHOUSE'" >&2
        exit 1
        ;;
esac

if [ "$BENCH_WAREHOUSE" = "external" ]; then
    if [ -z "$BENCH_S3_ENDPOINT" ] || [ -z "$BENCH_WAREHOUSE_LOCATION" ]; then
        echo "ERROR: BENCH_WAREHOUSE=external requires BENCH_S3_ENDPOINT and BENCH_WAREHOUSE_LOCATION" >&2
        exit 1
    fi
    WH_S3_ACCESS_KEY="${WH_S3_ACCESS_KEY:-$(aws configure get aws_access_key_id --profile "$BENCH_S3_PROFILE")}"
    WH_S3_SECRET_KEY="${WH_S3_SECRET_KEY:-$(aws configure get aws_secret_access_key --profile "$BENCH_S3_PROFILE")}"
    if [ -z "$WH_S3_ACCESS_KEY" ] || [ -z "$WH_S3_SECRET_KEY" ]; then
        echo "ERROR: could not resolve S3 credentials from profile '$BENCH_S3_PROFILE'" >&2
        exit 1
    fi
fi

if [ -n "$ATTACH_MODE" ]; then
    # coordinator-attach.toml (below) hardcodes the local test stack's
    # Polaris/RustFS as the primary catalog, so it does not get the
    # BENCH_WAREHOUSE=external templating tests/sqe-test.toml does.
    if [ "$BENCH_WAREHOUSE" != "local" ]; then
        echo "ERROR: BENCH_DATA_SOURCE=attach only supports BENCH_WAREHOUSE=local" >&2
        exit 1
    fi
    # Fail fast, before build/docker: benchmark-attach-golden.sh re-checks
    # these same vars, but that call happens after the stack and coordinator
    # are already up. Catching a missing var here avoids burning that time
    # and guarantees attach mode never silently falls back to a full load.
    : "${BENCH_GOLDEN_POLARIS_URL:?BENCH_DATA_SOURCE=attach requires BENCH_GOLDEN_POLARIS_URL}"
    : "${BENCH_GOLDEN_WAREHOUSE:?BENCH_DATA_SOURCE=attach requires BENCH_GOLDEN_WAREHOUSE}"
    : "${BENCH_GOLDEN_TOKEN:?BENCH_DATA_SOURCE=attach requires BENCH_GOLDEN_TOKEN}"
    : "${BENCH_S3_ENDPOINT:?BENCH_DATA_SOURCE=attach requires BENCH_S3_ENDPOINT (golden warehouse bucket)}"
    : "${BENCH_GOLDEN_S3_ACCESS_KEY:?BENCH_DATA_SOURCE=attach requires BENCH_GOLDEN_S3_ACCESS_KEY}"
    : "${BENCH_GOLDEN_S3_SECRET_KEY:?BENCH_DATA_SOURCE=attach requires BENCH_GOLDEN_S3_SECRET_KEY}"
fi

# Build profile: `release` (default) uses `cargo build --release` and
# runs binaries out of `target/release/`. `dev-release` keeps the same
# opt-level but drops thin-LTO, cranks codegen-units, and compiles
# incrementally — query perf stays representative while rebuilds after a
# small code change are minutes faster; use it when iterating on the
# coordinator between benchmark runs. `debug` skips optimization
# entirely: fastest compile, slowest queries, fine for smoke tests.
# Committed baseline numbers should still come from `release`.
PROFILE="${PROFILE:-release}"
case "$PROFILE" in
    release|debug|dev-release) ;;
    *)
        echo "ERROR: PROFILE must be 'release', 'dev-release' or 'debug', got: '$PROFILE'" >&2
        exit 1
        ;;
esac

# Parse options
ALL_BENCHMARKS=(tpch ssb tpcds tpcc tpce tpcbb clickbench bank)
BENCHMARKS=()
for arg in "$@"; do
    case "$arg" in
        --compare-trino) COMPARE_TRINO=1 ;;
        *) BENCHMARKS+=("$arg") ;;
    esac
done
if [ ${#BENCHMARKS[@]} -eq 0 ]; then
    if [ "$BENCH_TABLE_FORMAT" = "hive" ]; then
        BENCHMARKS=("${ATTACH_READ_ONLY_SUITES[@]}")
    else
        BENCHMARKS=("${ALL_BENCHMARKS[@]}")
    fi
fi
case "$BENCH_TABLE_FORMAT" in
    iceberg) ;;
    hive)
        # Hive tables have no row-level writes (tpcc/tpce/bank) and tpcbb
        # joins against a tpcds copy in the primary catalog.
        for b in "${BENCHMARKS[@]}"; do
            if ! is_attach_read_only "$b"; then
                echo "ERROR: BENCH_TABLE_FORMAT=hive supports ${ATTACH_READ_ONLY_SUITES[*]}, not $b" >&2
                exit 1
            fi
        done
        if [ -n "$ATTACH_MODE" ] || [ -n "$EXTERNAL_DATA" ] || [ "$BENCH_WAREHOUSE" != "local" ]; then
            echo "ERROR: BENCH_TABLE_FORMAT=hive runs against the local test stack only" >&2
            exit 1
        fi
        ;;
    *) echo "ERROR: BENCH_TABLE_FORMAT must be iceberg or hive, not '$BENCH_TABLE_FORMAT'" >&2; exit 1 ;;
esac

# Select port based on protocol
if [ "$BENCH_PROTOCOL" = "trino" ]; then
    BENCH_PORT="$BENCH_PORT_TRINO"
else
    BENCH_PORT="$BENCH_PORT_FLIGHT"
fi

cd "$ROOT_DIR"

# ── Build sqe-bench ───────────────────────────────────────────
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Building sqe-bench (profile: $PROFILE)..."
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
# sqe-server is its own crate (crates/sqe-server), not a sqe-coordinator bin.
if [ "$PROFILE" = "release" ]; then
    cargo build -p sqe-bench -p sqe-server --bin sqe-bench --bin sqe-server --release 2>&1
elif [ "$PROFILE" = "dev-release" ]; then
    cargo build -p sqe-bench -p sqe-server --bin sqe-bench --bin sqe-server --profile dev-release 2>&1
else
    cargo build -p sqe-bench -p sqe-server --bin sqe-bench --bin sqe-server 2>&1
fi
BENCH_BIN="$ROOT_DIR/target/$PROFILE/sqe-bench"
SQE_BIN="$ROOT_DIR/target/$PROFILE/sqe-server"

if [ ! -x "$BENCH_BIN" ]; then
    echo "ERROR: sqe-bench binary not found at $BENCH_BIN"
    exit 1
fi

echo "Binary: $BENCH_BIN"
echo ""

# ── Start test stack ──────────────────────────────────────────
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Starting test stack..."
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
if [ "$BENCH_WAREHOUSE" = "external" ]; then
    # Polaris performs the warehouse's S3 operations itself (metadata
    # writes, drop-with-purge), so it must carry the external endpoint
    # and credentials. Recreate so the env change applies; Polaris here
    # is in-memory, the bootstrap below repopulates it.
    # BENCH_POLARIS_S3_ENDPOINT: how POLARIS (inside docker) reaches the
    # warehouse when that differs from the host view. Needed when the
    # external store runs natively on a macOS host: the host uses
    # http://localhost:<port> while containers must use
    # http://host.docker.internal:<port>.
    export POLARIS_S3_ENDPOINT="${BENCH_POLARIS_S3_ENDPOINT:-$BENCH_S3_ENDPOINT}"
    export POLARIS_S3_ACCESS_KEY="$WH_S3_ACCESS_KEY"
    export POLARIS_S3_SECRET_KEY="$WH_S3_SECRET_KEY"
    export POLARIS_S3_REGION="$BENCH_S3_REGION"
    # No STS on S3-compatible endpoints like StorageGRID: skip Polaris'
    # credential subscoping or CREATE TABLE fails with STS 405.
    export POLARIS_SKIP_SUBSCOPING=true
    docker compose -f "$COMPOSE_FILE" up -d --force-recreate polaris
fi
docker compose -f "$COMPOSE_FILE" up -d

# Bootstrap (creates bucket, warehouse, grants)
if [ "$BENCH_WAREHOUSE" = "external" ]; then
    WAREHOUSE_MODE=external \
    EXT_S3_ENDPOINT="$BENCH_S3_ENDPOINT" \
    WAREHOUSE_LOCATION="$BENCH_WAREHOUSE_LOCATION" \
        "$SCRIPT_DIR/bootstrap-test.sh"
else
    "$SCRIPT_DIR/bootstrap-test.sh"
fi
echo ""

# ── Start SQE coordinator in background ───────────────────────
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Starting SQE coordinator..."
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
SQE_LOG_FILE="/tmp/sqe-bench-coord-$$.log"
if [ -n "$ATTACH_MODE" ]; then
    # coordinator-attach.toml is tests/sqe-test.toml plus a bearer_passthrough
    # auth provider that grants the admin role ATTACH's require_admin gate
    # needs (Task 2); same local Polaris/RustFS test stack otherwise, so
    # bootstrap-test.sh above still applies unchanged.
    SQE_CONFIG="$ROOT_DIR/tests/benchmark-attach/coordinator-attach.toml"
else
    SQE_CONFIG="$ROOT_DIR/tests/sqe-test.toml"
fi

# Generate a temp coordinator config when anything is external:
# - External data source: read_parquet() carries an inline `endpoint =>`
#   override, and the coordinator's SSRF gate (issue #46) rejects endpoint
#   hosts that are not in `[storage.tvf] allowed_http_hosts`.
# - External warehouse: SQE reads/writes the Iceberg tables with its
#   [storage] credentials, so that block must point at the external
#   endpoint instead of RustFS.
if [ -n "$EXTERNAL_DATA" ] || [ "$BENCH_WAREHOUSE" = "external" ]; then
    ENDPOINT_HOST=$(python3 -c "from urllib.parse import urlparse; import sys; print(urlparse(sys.argv[1]).hostname or '')" "$BENCH_S3_ENDPOINT")
    if [ -z "$ENDPOINT_HOST" ]; then
        # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
        echo "ERROR: could not parse host from BENCH_S3_ENDPOINT=$BENCH_S3_ENDPOINT" >&2
        exit 1
    fi
    SQE_CONFIG_EXT="/tmp/sqe-bench-config-$$.toml"
    touch "$SQE_CONFIG_EXT" && chmod 600 "$SQE_CONFIG_EXT"
    WH_MODE="$BENCH_WAREHOUSE" \
    WH_ENDPOINT="$BENCH_S3_ENDPOINT" \
    WH_ACCESS_KEY="${WH_S3_ACCESS_KEY:-}" \
    WH_SECRET_KEY="${WH_S3_SECRET_KEY:-}" \
    WH_REGION="$BENCH_S3_REGION" \
    python3 - "$ROOT_DIR/tests/sqe-test.toml" "$SQE_CONFIG_EXT" "$ENDPOINT_HOST" <<'PYEOF'
import os
import re
import sys
src, dst, host = sys.argv[1:4]
text = open(src).read()
anchor = "[storage.tvf]\n"
assert anchor in text, "tests/sqe-test.toml is missing the [storage.tvf] section"
# Include the loopback hosts so local-endpoint TVF calls keep working:
# an explicit allowed_http_hosts REPLACES the (empty) default entirely.
text = text.replace(anchor, anchor + f'allowed_http_hosts = ["{host}", "localhost", "127.0.0.1"]\n', 1)
if os.environ.get("WH_MODE") == "external":
    subs = {
        "s3_endpoint": os.environ["WH_ENDPOINT"],
        "s3_access_key": os.environ["WH_ACCESS_KEY"],
        "s3_secret_key": os.environ["WH_SECRET_KEY"],
        "s3_region": os.environ["WH_REGION"],
    }
    for key, value in subs.items():
        pattern = re.compile(rf'^{key} = ".*"$', re.MULTILINE)
        assert pattern.search(text), f"tests/sqe-test.toml is missing '{key}' under [storage]"
        text = pattern.sub(f'{key} = "{value}"', text)
open(dst, "w").write(text)
PYEOF
    SQE_CONFIG="$SQE_CONFIG_EXT"
    if [ -n "$EXTERNAL_DATA" ]; then
        # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
        echo "External data source: $BENCH_DATA_SOURCE (endpoint host '$ENDPOINT_HOST' allowlisted)"
    fi
    if [ "$BENCH_WAREHOUSE" = "external" ]; then
        echo "External warehouse: $BENCH_WAREHOUSE_LOCATION via $BENCH_S3_ENDPOINT"
    fi
fi

# Hive table format: the same suites, loaded as Hive external tables (Hive
# CTAS, Parquet) under one root instead of Iceberg, queried with
# `--catalog $HIVE_ROOT`. Reports are written as <suite>-hive-sf<N>-...,
# so they never count as an Iceberg baseline.
if [ "$BENCH_TABLE_FORMAT" = "hive" ]; then
    SQE_CONFIG_HIVE="/tmp/sqe-bench-hive-config-$$.toml"
    touch "$SQE_CONFIG_HIVE" && chmod 600 "$SQE_CONFIG_HIVE"
    # Hive reads and writes use the engine's storage credentials, which
    # `[storage.tvf] allowed_object_store_prefixes` limits; the key has to
    # land inside that existing table, not in a new one appended at the end.
    python3 - "$SQE_CONFIG" "$SQE_CONFIG_HIVE" "$BENCH_HIVE_LOCATION/" <<'PYEOF'
import sys
src, dst, prefix = sys.argv[1:]
text = open(src).read()
anchor = "[storage.tvf]\n"
assert anchor in text, f"{src} has no [storage.tvf] section"
assert "allowed_object_store_prefixes" not in text, f"{src} already sets allowed_object_store_prefixes"
text = text.replace(anchor, f'{anchor}allowed_object_store_prefixes = ["{prefix}"]\n', 1)
open(dst, "w").write(text)
PYEOF
    printf '\n[[hive.roots]]\nname = "%s"\nlocation = "%s/"\n' \
        "$HIVE_ROOT" "$BENCH_HIVE_LOCATION" >> "$SQE_CONFIG_HIVE"
    SQE_CONFIG="$SQE_CONFIG_HIVE"
    echo "Hive table format: root '$HIVE_ROOT' at $BENCH_HIVE_LOCATION/"
fi

# Fail fast if any coordinator port is already bound. A stale coordinator
# from a previous run silently steals the health probe below and the bench
# then runs against the wrong binary -- something we burned hours debugging
# when a pre-streaming coordinator was still holding :18080.
for port in 60051 18080 19090; do
    if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
        echo " FAILED: port $port is already bound. Kill the stale process and retry:"
        echo "   lsof -nP -iTCP:$port -sTCP:LISTEN"
        exit 1
    fi
done

RUST_LOG="${RUST_LOG:-sqe=info,warn}" \
    "$SQE_BIN" "$SQE_CONFIG" \
    > "$SQE_LOG_FILE" 2>&1 &
SQE_PID=$!

# ── Cleanup handler ───────────────────────────────────────────
# Installed as soon as the coordinator runs: a failure in any later setup
# step (Trino start, catalog attach) otherwise exits under `set -e` and
# leaves the coordinator holding :60051 for the next run.
cleanup() {
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Cleaning up..."
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    kill "$SQE_PID" 2>/dev/null || true
    # Graceful shutdown can stall on open client connections; give it 15s.
    for _ in $(seq 1 15); do
        kill -0 "$SQE_PID" 2>/dev/null || break
        sleep 1
    done
    kill -9 "$SQE_PID" 2>/dev/null || true
    wait "$SQE_PID" 2>/dev/null || true
    # Preserve the coordinator log so a post-mortem is possible after a
    # crash or OOM kill. Old /tmp files are evicted by the OS in due course,
    # and disk cost is negligible versus the debugging value on large-scale
    # benchmark runs.
    if [ -f "$SQE_LOG_FILE" ]; then
        echo "Coordinator log preserved at: $SQE_LOG_FILE"
    fi
    if [ -n "${TRINO_CONTAINER:-}" ]; then
        docker stop trino-bench 2>/dev/null || true
    fi
    rm -f "${SQE_CONFIG_EXT:-}" "${SQE_CONFIG_HIVE:-}"
    # Don't tear down docker -- leave it for subsequent runs
    echo "Done."
}
trap cleanup EXIT

# Wait for coordinator to be ready
echo -n "Waiting for SQE coordinator (may take a while on first build)..."
for i in $(seq 1 300); do
    if curl -so /dev/null "http://localhost:18080/v1/info" 2>/dev/null; then
        echo " ready (PID $SQE_PID)"
        break
    fi
    if ! kill -0 "$SQE_PID" 2>/dev/null; then
        echo " FAILED (coordinator exited)"
        echo "Last 20 lines of coordinator log:"
        tail -20 "$SQE_LOG_FILE"
        exit 1
    fi
    if [ "$i" -eq 300 ]; then
        echo " TIMEOUT"
        kill "$SQE_PID" 2>/dev/null || true
        exit 1
    fi
    echo -n "."
    sleep 1
done
echo ""

# ── Start Trino container (if --compare-trino) ──────────────
TRINO_CONTAINER=""
if [ -n "$COMPARE_TRINO" ]; then
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Starting Trino container for comparison..."
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    # Get a Polaris OAuth token for Trino
    POLARIS_TOKEN=$(curl -sf -X POST "http://localhost:18181/api/catalog/v1/oauth/tokens" \
        -d "grant_type=client_credentials&client_id=root&client_secret=s3cr3t&scope=PRINCIPAL_ROLE:ALL" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

    # Get the Polaris container IP on the test stack network
    # Resolve containers through compose, not by hardcoded name: the
    # compose project is named after the checkout directory, so a name
    # like "sqlengine-polaris-1" only exists when the repo lives in a
    # directory called "sqlengine" (a worktree checkout silently gets a
    # dead or missing container, Trino's catalog URI becomes garbage, and
    # Trino exits right after "ready").
    POLARIS_IP=$(docker inspect "$(docker compose -f "$COMPOSE_FILE" ps -q polaris)" --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')

    # Trino must join the test stack's compose network. The catalog URI
    # below points at Polaris' compose-network IP, and on a Linux host
    # user-defined bridge networks are isolated from the default bridge,
    # so a Trino container left on the default bridge fails every catalog
    # call with ICEBERG_CATALOG_ERROR after a ~4.5min connect timeout
    # (macOS masks this). Published ports (-p) still work on a
    # user-defined network, so localhost:${TRINO_PORT} is unaffected.
    STACK_NETWORK=$(docker inspect "$(docker compose -f "$COMPOSE_FILE" ps -q polaris)" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}')

    # Trino's S3 target follows the warehouse: RustFS (via container IP)
    # in local mode, the external endpoint otherwise — then SQE and Trino
    # fetch table data over the identical network path.
    if [ "$BENCH_WAREHOUSE" = "external" ]; then
        TRINO_S3_ENDPOINT="$BENCH_S3_ENDPOINT"
        TRINO_S3_ACCESS_KEY="$WH_S3_ACCESS_KEY"
        TRINO_S3_SECRET_KEY="$WH_S3_SECRET_KEY"
        TRINO_S3_REGION="$BENCH_S3_REGION"
    else
        RUSTFS_IP=$(docker inspect "$(docker compose -f "$COMPOSE_FILE" ps -q rustfs)" --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
        TRINO_S3_ENDPOINT="http://${RUSTFS_IP}:9000"
        TRINO_S3_ACCESS_KEY="$S3_ACCESS_KEY"
        TRINO_S3_SECRET_KEY="$S3_SECRET_KEY"
        TRINO_S3_REGION="$S3_REGION"
    fi

    # Create Trino catalog config (may carry external credentials)
    mkdir -p /tmp/trino-bench/catalog
    touch /tmp/trino-bench/catalog/iceberg.properties
    # 640, not 600: the Trino image runs as uid 1000, and on Linux the bind
    # mount keeps host ownership, so a 600 file owned by any other host user
    # is unreadable and Trino exits at startup. The container joins our group
    # (`--group-add` below) to read it. Docker Desktop's file sharing hides
    # the problem on macOS.
    chmod 640 /tmp/trino-bench/catalog/iceberg.properties
    cat > /tmp/trino-bench/catalog/iceberg.properties << TRINOEOF
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://${POLARIS_IP}:8181/api/catalog
iceberg.rest-catalog.warehouse=test_warehouse
iceberg.rest-catalog.security=OAUTH2
iceberg.rest-catalog.oauth2.token=${POLARIS_TOKEN}
fs.native-s3.enabled=true
s3.endpoint=${TRINO_S3_ENDPOINT}
s3.region=${TRINO_S3_REGION}
s3.path-style-access=true
s3.aws-access-key=${TRINO_S3_ACCESS_KEY}
s3.aws-secret-key=${TRINO_S3_SECRET_KEY}
TRINOEOF

    # Query memory must fit inside the JVM heap (80% of container memory).
    # Uncapped, the 8GB default matches the historical behavior. With a
    # TRINO_MEMORY cap, a fixed 8GB can exceed the heap and Trino exits at
    # startup with "Configuration is invalid" — the wait loop then times
    # out and the comparison is silently skipped. Derive 50% of the cap
    # instead (floored at 1GB): that is ~62% of the heap, which the rig
    # configs have run safely, while the earlier 30% (12g -> 3GB) made
    # Trino fail SF10 q18/q21 hash joins that fit fine in half the
    # container — an unfair handicap in the comparison. TRINO_QUERY_MEMORY
    # overrides the derivation explicitly.
    TRINO_QUERY_MEM="${TRINO_QUERY_MEMORY:-8GB}"
    if [ -n "$TRINO_MEMORY" ] && [ -z "${TRINO_QUERY_MEMORY:-}" ]; then
        TRINO_QUERY_MEM=$(python3 -c "
import re
m = re.fullmatch(r'(\d+(?:\.\d+)?)([kmgt]?)b?', '$TRINO_MEMORY'.lower())
n, u = float(m.group(1)), m.group(2)
gb = n * {'k': 1/2**20, 'm': 1/2**10, 'g': 1, 't': 2**10, '': 1/2**30}[u]
print(f'{max(1, int(gb * 0.5))}GB')")
    fi

    cat > /tmp/trino-bench/config.properties << TRINOEOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
# The image sizes the JVM heap at 80% of container memory (~13GB on a
# 16GB Docker VM), but query memory defaults to 30% of heap (~4GB).
# Raise it so SF10 hash joins are not unfairly memory-starved vs SQE.
query.max-memory=${TRINO_QUERY_MEM}
query.max-memory-per-node=${TRINO_QUERY_MEM}
TRINOEOF

    # Stop any existing Trino container
    docker stop trino-bench 2>/dev/null || true
    sleep 1

    if lsof -nP -iTCP:"$TRINO_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
        echo " FAILED: Trino port $TRINO_PORT is already bound. Free it or pick another:"
        echo "   lsof -nP -iTCP:$TRINO_PORT -sTCP:LISTEN"
        echo "   TRINO_PORT=38090 make benchmark_sf1_trino"
        exit 1
    fi

    # Pull ahead of `docker run` so image download time does not eat the
    # readiness wait below (a first-time pull once silently disabled the
    # whole comparison).
    docker pull "$TRINO_IMAGE" 2>&1 | tail -1

    TRINO_MEMORY_ARGS=()
    if [ -n "$TRINO_MEMORY" ]; then
        TRINO_MEMORY_ARGS=(--memory "$TRINO_MEMORY")
    fi
    TRINO_NETWORK_ARGS=()
    if [ -n "$STACK_NETWORK" ]; then
        TRINO_NETWORK_ARGS=(--network "$STACK_NETWORK")
    fi
    TRINO_CONTAINER=$(docker run -d --rm \
        --name trino-bench \
        --group-add "$(id -g)" \
        -p "${TRINO_PORT}:8080" \
        ${TRINO_NETWORK_ARGS[@]+"${TRINO_NETWORK_ARGS[@]}"} \
        ${TRINO_MEMORY_ARGS[@]+"${TRINO_MEMORY_ARGS[@]}"} \
        -v /tmp/trino-bench/catalog/iceberg.properties:/etc/trino/catalog/iceberg.properties:ro \
        -v /tmp/trino-bench/config.properties:/etc/trino/config.properties:ro \
        "$TRINO_IMAGE")

    echo -n "Waiting for Trino..."
    for i in $(seq 1 180); do
        if curl -sf "http://localhost:${TRINO_PORT}/v1/info" >/dev/null 2>&1; then
            echo " ready"
            break
        fi
        # `--rm` deletes a container that exits, so a Trino that dies at
        # startup (bad config, unreadable catalog file) is gone, logs and
        # all. Stop waiting the moment it disappears instead of six minutes on.
        if ! docker inspect trino-bench >/dev/null 2>&1; then
            echo " EXITED"
            echo "  WARNING: TRINO DID NOT COME UP: the container exited during startup;"
            echo "  rerun it in the foreground to see why:"
            echo "    docker run --rm -v /tmp/trino-bench/catalog/iceberg.properties:/etc/trino/catalog/iceberg.properties:ro $TRINO_IMAGE"
            COMPARE_TRINO=""
            break
        fi
        if [ "$i" -eq 180 ]; then
            echo " TIMEOUT"
            echo "  WARNING: TRINO DID NOT COME UP — the Trino comparison is DISABLED for this run"
            COMPARE_TRINO=""
        fi
        echo -n "."
        sleep 2
    done
    # Wait for Trino's Iceberg catalog to fully initialize (needs ~15-20s after HTTP ready)
    echo -n "  Waiting for Trino catalog (20s)..."
    sleep 20
    echo " done"
    echo "  Trino ${TRINO_IMAGE} on port ${TRINO_PORT}"
fi

# ── Attach golden catalog (BENCH_DATA_SOURCE=attach) ──────────
# ATTACH is coordinator-wide and persists for the coordinator's lifetime, so
# one shot here covers every suite in this run; scripts/benchmark-test.sh
# threads --catalog golden into each `sqe-bench test` call below.
BENCH_TEST_CATALOG=""
if [ -n "$ATTACH_MODE" ]; then
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Attach mode: attaching golden catalog..."
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    bash "$SCRIPT_DIR/benchmark-attach-golden.sh"
    BENCH_TEST_CATALOG="golden"
fi

# ── Run benchmarks ────────────────────────────────────────────
TOTAL_PASS=0
TOTAL_FAIL=0
TOTAL_ERROR=0
RESULTS=()
# Collect per-benchmark summary lines: "name:pass:fail:diff:skip:error:total:ms"
SUMMARIES=()

# Track whether TPC-DS tables have been loaded (needed by TPC-BB)
TPCDS_LOADED=""

# Hive table format: Hive DROP TABLE removes the manifest, never the data,
# so a reload into a non-empty LOCATION would read old and new files as one
# table. Empty the dedicated prefix once, before any suite loads into it.
HIVE_LOAD_ARGS=()
HIVE_TEST_ARGS=()
if [ "$BENCH_TABLE_FORMAT" = "hive" ]; then
    echo ""
    echo "  Hive: clearing $BENCH_HIVE_LOCATION/ on the test stack"
    AWS_ACCESS_KEY_ID="s3admin" AWS_SECRET_ACCESS_KEY="s3adminpw" \
        aws --endpoint-url "http://localhost:19000" --region us-east-1 \
        s3 rm "$BENCH_HIVE_LOCATION/" --recursive --only-show-errors
    HIVE_LOAD_ARGS=(--catalog "$HIVE_ROOT" --hive-location "$BENCH_HIVE_LOCATION")
    HIVE_TEST_ARGS=(--catalog "$HIVE_ROOT" --result-label hive)
fi

# Namespace suffix for a scale, as sqe-bench's `bench_namespace` writes it
# (`1` -> `1`, `0.1` -> `0_1`).
SCALE_FMT=$(python3 -c "s='$BENCH_SCALE'; print((s.rstrip('0').rstrip('.') if '.' in s else s).replace('.','_'))")

for BENCH in "${BENCHMARKS[@]}"; do
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Benchmark: $(echo "$BENCH" | tr '[:lower:]' '[:upper:]') (SF${BENCH_SCALE})"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    # TPC-BB reuses all TPC-DS tables.  Ensure they are generated and loaded
    # before the TPC-BB-specific tables are added. tpcbb is NOT an attach
    # read-only suite (its own web_clickstreams/product_reviews tables
    # aren't published to golden), so it always needs a real TPC-DS copy in
    # the PRIMARY catalog to join against -- including in attach mode, where
    # golden's tpcds is a different catalog and doesn't help tpcbb. This runs
    # regardless of ATTACH_MODE.
    if [ "$BENCH" = "tpcbb" ] && [ -z "$TPCDS_LOADED" ] && uses_direct_sink "$BENCH"; then
        echo ""
        echo "  [pre] TPC-BB requires TPC-DS tables — generating straight into tpcds_sf${SCALE_FMT}..."
        # The coordinator restart after TPC-BB's own direct load below makes
        # these tables visible too.
        if ! direct_generate tpcds "tpcds_sf${SCALE_FMT}" --scale "$BENCH_SCALE"; then
            echo "  ✗ Failed to load TPC-DS prerequisite tables for TPC-BB"
            RESULTS+=("$BENCH: PREREQ_FAILED")
            TOTAL_ERROR=$((TOTAL_ERROR + 1))
            continue
        fi
        TPCDS_LOADED=1
        echo "  ✓ TPC-DS tables loaded for TPC-BB"
    elif [ "$BENCH" = "tpcbb" ] && [ -z "$TPCDS_LOADED" ]; then
        echo ""
        echo "  [pre] TPC-BB requires TPC-DS tables — generating and loading into the primary catalog..."
        if [ -z "$EXTERNAL_DATA" ]; then
            "$BENCH_BIN" generate tpcds \
                --scale "$BENCH_SCALE" \
                --output "$BENCH_DATA_DIR" 2>&1 || true
        fi
        # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
        AWS_SECRET_ACCESS_KEY="$DATA_S3_SECRET_KEY" "$BENCH_BIN" load tpcds --host "$BENCH_HOST" \
            --scale "$BENCH_SCALE" \
            --data "$DATA_PATH" \
            --protocol "$BENCH_PROTOCOL" \
            --port "$BENCH_PORT" \
            --username "$SQE_USERNAME" \
            --password "$SQE_PASSWORD" \
            --s3-access-key "$DATA_S3_ACCESS_KEY" \
            --s3-endpoint "$DATA_S3_ENDPOINT" \
            --s3-region "$DATA_S3_REGION" \
            --clean 2>&1 || {
            echo "  ✗ Failed to load TPC-DS prerequisite tables for TPC-BB"
            RESULTS+=("$BENCH: PREREQ_FAILED")
            TOTAL_ERROR=$((TOTAL_ERROR + 1))
            continue
        }
        TPCDS_LOADED=1
        echo "  ✓ TPC-DS tables loaded for TPC-BB"
    fi

    if [ "$BENCH" = "bank" ] || uses_direct_sink "$BENCH"; then
        # ── Steps 1+2 (bank + DIRECT_SINK_SUITES): generate straight into Iceberg ──
        # No staging parquet, no CTAS through the engine: sqe-bench writes
        # parquet to the warehouse with `load`'s partitioning and commits
        # via the Iceberg REST API (bank: one snapshot per trading day).
        # `--clean` drops + recreates the tables, so a retry is idempotent.
        # TPC-BB's own tables live in the TPC-DS namespace it joins against.
        DIRECT_NS="${BENCH}_sf${SCALE_FMT}"
        if [ "$BENCH" = "tpcbb" ]; then DIRECT_NS="tpcds_sf${SCALE_FMT}"; fi
        if [ "$BENCH" = "bank" ]; then
            BANK_ROWS_PER_DAY=$(python3 -c "print(max(1, int(2_000_000 * float('$BENCH_SCALE'))))")
            BANK_CUSTOMERS=$(python3 -c "print(max(100, int(100_000 * float('$BENCH_SCALE'))))")
            DIRECT_ARGS=(--days 12 --rows-per-day "$BANK_ROWS_PER_DAY" --customers "$BANK_CUSTOMERS")
            DIRECT_WHAT="12 days x ${BANK_ROWS_PER_DAY} rows/day"
        else
            DIRECT_ARGS=(--scale "$BENCH_SCALE")
            DIRECT_WHAT="SF${BENCH_SCALE}; BENCH_LOAD_MODE=load stages Parquet instead"
        fi
        echo ""
        echo "  [1-2/3] Generating straight into Iceberg (${DIRECT_WHAT})..."
        LOAD_START=$(date +%s)
        LOAD_ATTEMPTS=2
        LOAD_OK=0
        for attempt in $(seq 1 "$LOAD_ATTEMPTS"); do
            if direct_generate "$BENCH" "$DIRECT_NS" "${DIRECT_ARGS[@]}"; then
                LOAD_OK=1
                break
            fi
            if [ "$attempt" -lt "$LOAD_ATTEMPTS" ]; then
                echo "  ⚠ Load attempt $attempt failed, retrying after 3s..."
                sleep 3
            fi
        done
        if [ "$LOAD_OK" -ne 1 ]; then
            echo "  ✗ Load FAILED for $BENCH after $LOAD_ATTEMPTS attempts"
            RESULTS+=("$BENCH: LOAD_FAILED")
            TOTAL_ERROR=$((TOTAL_ERROR + 1))
            continue
        fi
        LOAD_END=$(date +%s)
        echo "  ✓ Loaded in $((LOAD_END - LOAD_START))s"
        if [ "$BENCH" = "tpcds" ]; then TPCDS_LOADED=1; fi

        # A direct load bypasses the engine (Iceberg REST commits from
        # sqe-bench), and the coordinator's catalog caches the
        # namespace listing: tables committed behind its back come back
        # "table not found" until a restart. Bounce the coordinator so
        # the test step sees the freshly committed namespace.
        echo "  Restarting coordinator to pick up externally committed tables..."
        kill "$SQE_PID" 2>/dev/null || true
        wait "$SQE_PID" 2>/dev/null || true
        RUST_LOG="${RUST_LOG:-sqe=info,warn}" \
            "$SQE_BIN" "$SQE_CONFIG" \
            >> "$SQE_LOG_FILE" 2>&1 &
        SQE_PID=$!
        for i in $(seq 1 60); do
            if curl -so /dev/null "http://localhost:18080/v1/info" 2>/dev/null; then
                echo "  ✓ Coordinator restarted (PID $SQE_PID)"
                break
            fi
            if ! kill -0 "$SQE_PID" 2>/dev/null; then
                echo "  ✗ Coordinator failed to restart"
                break
            fi
            sleep 1
        done
    else

    if [ -n "$ATTACH_MODE" ] && is_attach_read_only "$BENCH"; then
        echo ""
        echo "  [1-2/3] Attach mode: skipping generate+load, querying golden.$BENCH via catalog=$BENCH_TEST_CATALOG"
        # Deliberately do NOT set TPCDS_LOADED=1 here even for BENCH=tpcds:
        # that data lives only in the golden catalog, not the primary one,
        # and TPCDS_LOADED gates the tpcbb prereq load above, which needs a
        # real copy in the PRIMARY catalog. Leaving it unset makes tpcbb
        # self-heal with its own tpcds load when it runs later in this suite.
    else

    # ── Step 1: Generate ──────────────────────────────────────
    echo ""
    if [ -n "$EXTERNAL_DATA" ]; then
        echo "  [1/3] Using pre-published data: $DATA_PATH/$BENCH/sf$BENCH_SCALE"
    else
        echo "  [1/3] Generating data..."
        GEN_START=$(date +%s)
        if ! "$BENCH_BIN" generate "$BENCH" \
            --scale "$BENCH_SCALE" \
            --output "$BENCH_DATA_DIR" 2>&1; then
            echo "  ✗ Generation FAILED for $BENCH"
            RESULTS+=("$BENCH: GENERATE_FAILED")
            TOTAL_ERROR=$((TOTAL_ERROR + 1))
            continue
        fi
        GEN_END=$(date +%s)
        echo "  ✓ Generated in $((GEN_END - GEN_START))s"
    fi

    # ── Step 2: Load ──────────────────────────────────────────
    #
    # We retry the load step once on failure. Polaris occasionally returns a
    # 403 "Access Key Id does not exist" from RustFS when writing the first
    # metadata file for a large CTAS — the auth state recovers within a few
    # seconds. The `--clean` flag makes the load idempotent (drop + reload),
    # so a second attempt is safe; if both fail it's a real failure, not a
    # transient blip. Tracked at ~3% rate in the May-2026 SF1 sweeps.
    echo ""
    echo "  [2/3] Loading into SQE..."
    # Translate the BENCH_BLOOM_FILTER env toggle into the load flag. Any
    # non-empty, non-"0"/"false" value turns it on. Lowercase via tr for
    # bash 3.2 (macOS) which lacks the ${var,,} expansion.
    BLOOM_ARGS=()
    case "$(printf '%s' "$BENCH_BLOOM_FILTER" | tr '[:upper:]' '[:lower:]')" in
        ""|0|false|no|off) ;;
        *) BLOOM_ARGS=(--bloom-filter); echo "  (bloom filters ON for join-key columns)" ;;
    esac
    PUFFIN_ARGS=()
    if [ -n "$BENCH_PUFFIN_STATS" ]; then
        PUFFIN_ARGS=(--puffin-stats)
        echo "  (Puffin NDV sidecars ON; coordinator query.puffin_statistics=true)"
    fi
    if [ -n "$BENCH_STATS_REGISTRY" ]; then
        echo "  (DataFusion statistics registry ON; coordinator query.statistics_registry=true)"
    fi
    LOAD_START=$(date +%s)
    LOAD_ATTEMPTS=2
    LOAD_OK=0
    for attempt in $(seq 1 "$LOAD_ATTEMPTS"); do
        # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
        if AWS_SECRET_ACCESS_KEY="$DATA_S3_SECRET_KEY" "$BENCH_BIN" load "$BENCH" --host "$BENCH_HOST" \
            --scale "$BENCH_SCALE" \
            --data "$DATA_PATH" \
            --protocol "$BENCH_PROTOCOL" \
            --port "$BENCH_PORT" \
            --username "$SQE_USERNAME" \
            --password "$SQE_PASSWORD" \
            --s3-access-key "$DATA_S3_ACCESS_KEY" \
            --s3-endpoint "$DATA_S3_ENDPOINT" \
            --s3-region "$DATA_S3_REGION" \
            ${BLOOM_ARGS[@]+"${BLOOM_ARGS[@]}"} \
            ${PUFFIN_ARGS[@]+"${PUFFIN_ARGS[@]}"} \
            ${HIVE_LOAD_ARGS[@]+"${HIVE_LOAD_ARGS[@]}"} \
            --clean 2>&1; then
            LOAD_OK=1
            break
        fi
        if [ "$attempt" -lt "$LOAD_ATTEMPTS" ]; then
            echo "  ⚠ Load attempt $attempt failed, retrying after 3s..."
            sleep 3
        fi
    done
    if [ "$LOAD_OK" -ne 1 ]; then
        echo "  ✗ Load FAILED for $BENCH after $LOAD_ATTEMPTS attempts"
        RESULTS+=("$BENCH: LOAD_FAILED")
        TOTAL_ERROR=$((TOTAL_ERROR + 1))
        continue
    fi
    LOAD_END=$(date +%s)
    echo "  ✓ Loaded in $((LOAD_END - LOAD_START))s"
    if [ "$BENCH" = "tpcds" ]; then TPCDS_LOADED=1; fi

    fi # end attach-mode skip for read-only suites

    fi # end bank / staged-load branch

    # ── Step 3: Test ──────────────────────────────────────────
    echo ""
    echo "  [3/3] Running queries..."
    # BENCH_TEST_CATALOG is set once for the whole run (ATTACH is
    # coordinator-wide), but only the read-only suites actually live in the
    # golden catalog -- tpcc/tpce/bank/tpcbb still loaded into the primary
    # catalog above even in attach mode, so they must NOT get --catalog
    # golden here.
    CATALOG_ARGS=()
    if [ -n "$ATTACH_MODE" ] && is_attach_read_only "$BENCH"; then
        CATALOG_ARGS=(--catalog "$BENCH_TEST_CATALOG")
    fi
    TEST_LOG="/tmp/sqe-bench-test-$$.log"
    # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
    "$BENCH_BIN" test "$BENCH" --host "$BENCH_HOST" \
        --scale "$BENCH_SCALE" \
        --protocol "$BENCH_PROTOCOL" \
        --port "$BENCH_PORT" \
        --username "$SQE_USERNAME" \
        --password "$SQE_PASSWORD" \
        ${CATALOG_ARGS[@]+"${CATALOG_ARGS[@]}"} \
        ${HIVE_TEST_ARGS[@]+"${HIVE_TEST_ARGS[@]}"} 2>&1 | tee "$TEST_LOG" || true

    # Parse the BENCH_SUMMARY line: name:pass:fail:diff:skip:error:total:ms
    SUMMARY_LINE=$(grep "^BENCH_SUMMARY:" "$TEST_LOG" | tail -1)
    rm -f "$TEST_LOG"
    if [ -n "$SUMMARY_LINE" ]; then
        SUMMARIES+=("$SUMMARY_LINE")
        RESULTS+=("$BENCH: DONE")
        TOTAL_PASS=$((TOTAL_PASS + 1))
    else
        SUMMARIES+=("BENCH_SUMMARY:$BENCH:0:0:0:0:0:0:0")
        RESULTS+=("$BENCH: FAIL (no summary)")
        TOTAL_FAIL=$((TOTAL_FAIL + 1))
    fi

    # ── Step 4 (optional): Compare with Trino ────────────────
    if [ -n "$COMPARE_TRINO" ]; then
        echo ""
        echo "  [4/4] Comparing SQE vs Trino..."

        # Verify Trino is still running and responsive.
        if ! curl -sf "http://localhost:${TRINO_PORT}/v1/info" >/dev/null 2>&1; then
            echo "  ⚠ Trino not reachable, skipping comparison"
        else
            # nosemgrep: opt.aikido.semgrep-rules.ai.ai-best-practices.hooks-dns-exfiltration.hooks-dns-exfiltration-generic
            "$BENCH_BIN" compare "$BENCH" --sqe-host "$BENCH_HOST" \
                --scale "$BENCH_SCALE" \
                --sqe-port "$BENCH_PORT_FLIGHT" \
                --sqe-username "${SQE_USERNAME:-root}" \
                --sqe-password "${SQE_PASSWORD:-s3cr3t}" \
                --trino-url "http://localhost:${TRINO_PORT}" \
                --trino-user admin \
                --output "benchmarks/results" 2>&1 || {
                echo "  ⚠ Comparison had errors (some queries may differ)"
            }
        fi
    fi

    # ── Clean up generated data for this benchmark ────────────
    # Keep tpcds data if tpcbb still needs it (tpcbb loads into tpcds namespace)
    if [ -n "$EXTERNAL_DATA" ]; then
        : # nothing staged locally
    elif [ "$BENCH" = "tpcds" ] && [[ " ${BENCHMARKS[*]} " =~ " tpcbb " ]]; then
        echo "  (keeping tpcds data — needed by tpcbb)"
    else
        rm -rf "${BENCH_DATA_DIR:?}/$BENCH"
    fi
done

# ── Summary table ─────────────────────────────────────────────
echo ""
COMPARE_LABEL=""
if [ -n "$COMPARE_TRINO" ]; then COMPARE_LABEL=" + Trino comparison"; fi
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Benchmark Results (SF${BENCH_SCALE}, $(echo "$BENCH_PROTOCOL" | tr '[:lower:]' '[:upper:]')${COMPARE_LABEL})"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
printf "  %-14s %5s %5s %5s %5s %5s %5s %8s\n" "Benchmark" "Pass" "Fail" "Diff" "Skip" "Error" "Total" "Time"
echo "  ─────────────────────────────────────────────────────────────────"

SUM_PASS=0; SUM_FAIL=0; SUM_DIFF=0; SUM_SKIP=0; SUM_ERROR=0; SUM_TOTAL=0; SUM_MS=0

for S in "${SUMMARIES[@]+"${SUMMARIES[@]}"}"; do
    # Parse BENCH_SUMMARY:name:pass:fail:diff:skip:error:total:ms
    IFS=':' read -r _ NAME PASS FAIL DIFF SKIP ERR TOTAL MS <<< "$S"
    TIME_S=$(echo "scale=1; $MS / 1000" | bc 2>/dev/null || echo "0.0")
    printf "  %-14s %5s %5s %5s %5s %5s %5s %7ss\n" "$NAME" "$PASS" "$FAIL" "$DIFF" "$SKIP" "$ERR" "$TOTAL" "$TIME_S"
    SUM_PASS=$((SUM_PASS + PASS))
    SUM_FAIL=$((SUM_FAIL + FAIL))
    SUM_DIFF=$((SUM_DIFF + DIFF))
    SUM_SKIP=$((SUM_SKIP + SKIP))
    SUM_ERROR=$((SUM_ERROR + ERR))
    SUM_TOTAL=$((SUM_TOTAL + TOTAL))
    SUM_MS=$((SUM_MS + MS))
done

echo "  ─────────────────────────────────────────────────────────────────"
SUM_TIME_S=$(echo "scale=1; $SUM_MS / 1000" | bc 2>/dev/null || echo "0.0")
printf "  %-14s %5s %5s %5s %5s %5s %5s %7ss\n" "TOTAL" "$SUM_PASS" "$SUM_FAIL" "$SUM_DIFF" "$SUM_SKIP" "$SUM_ERROR" "$SUM_TOTAL" "$SUM_TIME_S"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo ""
echo "  Reports: benchmarks/results/"

# Exit with failure if any query failed
if [ $((SUM_FAIL + SUM_ERROR)) -gt 0 ]; then
    exit 1
fi
