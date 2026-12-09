# SQE top-level Makefile.
#
# Convenience wrappers around cargo, mdbook, and the ebook build pipeline.
# The actual build logic lives in:
#   - cargo (Cargo.toml): Rust binaries `sqe-cli` and `sqe-server`
#   - mdbook (docs/site/book/book.toml): the rust book
#   - pandoc (docs/site/ebook/Makefile): the PDF / EPUB ebook
#
# This Makefile orchestrates them so a contributor can run `make rustbook`
# without remembering the mdbook invocation. `make all` is the full gate:
# supply-chain audit, unit tests, deployable image, benchmark sweep (add
# `make all_trino` for the SQE-vs-Trino comparison). The old docs+image
# meaning of `all` is now `make docs-and-image`.

# ── Configuration ─────────────────────────────────────────────────────────
CARGO        ?= cargo
MDBOOK       ?= mdbook
BOOK_DIR     := docs/site/book
EBOOK_DIR    := docs/site/ebook
BOOK_OUT     := target/book
RELEASE_BIN  := target/release
DEBUG_BIN    := target/debug

# Which crate / binary names cargo knows about.
BIN_CLI      := sqe-cli
BIN_SERVER   := sqe-server

# ── Container image (adapted from data-platform/Makefile) ──────────────────
# Two build paths:
#   * `build` (and `sbom`) produce a LOCAL single-arch image via plain
#     `docker build`, loaded into the local image store for `docker run`/scan.
#   * `push` produces a multi-arch image (amd64+arm64) via `docker buildx` and
#     pushes it straight to the registry (manifest lists can't be `--load`ed).
#
# One Dockerfile. Kitchen-sink backends are a build-arg (the previous
# Dockerfile.full). Slim REST image: `make CATALOG_FEATURES= build`.
DOCKER         ?= docker
SQE_DOCKERFILE ?= Dockerfile
CATALOG_FEATURES ?= sqe-catalog/full-backends

# Optional registry/namespace prefix for the LOCAL `build`. Empty = bare name.
# A trailing slash is added automatically when set.
REGISTRY     ?=
IMAGE_PREFIX := $(if $(REGISTRY),$(REGISTRY)/,)
SQE_IMAGE    := $(IMAGE_PREFIX)sqe

# Registry namespace `make push` tags into. `make login` (or `docker login`)
# must run first; credentials come from ./.env or REGISTRY_USER /
# REGISTRY_PASSWORD in the environment and are never written to this file.
PUSH_REGISTRY ?= repo.sovereign-data.org/chameleon
REGISTRY_HOST := $(firstword $(subst /, ,$(PUSH_REGISTRY)))
PUSH_SQE      := $(PUSH_REGISTRY)/sqe

# Multi-arch push platforms, the mutable tag `make latest` writes, and
# the dedicated buildx builder (the default `docker` driver can't emit manifest
# lists, so `push` bootstraps this builder on demand).
PLATFORMS      ?= linux/amd64,linux/arm64
LATEST_TAG     ?= latest
BUILDX_BUILDER ?= sqe-multiarch

# Image tag = this repo's git short SHA: immutable, pins the exact commit, and
# matches CI's CI_COMMIT_SHORT_SHA. Override with `make IMAGE_TAG=<custom>`.
VCS_REF      := $(shell git rev-parse --short HEAD 2>/dev/null)
GIT_REVISION := $(shell git rev-parse HEAD 2>/dev/null)
IMAGE_TAG    ?= $(VCS_REF)
BUILD_DATE   := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
DATE         := $(shell date +%Y-%m-%d)
SBOM_DIR     := sbom

# `make sqe-config` stages every quickstart/*/sqe.toml into dist/sqe-config/
# for deployment (the runtime image is config-less: configs are mounted, see
# the data-platform quickstart compose). Override the source/output dirs below.
CONFIG_SRC_DIR ?= quickstart
CONFIG_OUT_DIR ?= dist/sqe-config

# Build args declared by the SQE Dockerfile(s) and stamped into OCI labels.
SQE_BUILD_ARGS := \
	--build-arg BUILD_DATE=$(BUILD_DATE) \
	--build-arg GIT_REVISION=$(GIT_REVISION) \
	--build-arg VERSION=$(IMAGE_TAG) \
	--build-arg CATALOG_FEATURES=$(CATALOG_FEATURES)

# ── Benchmarks ─────────────────────────────────────────────────────────────
# `make benchmark_sf1` etc. wrap scripts/benchmark-make-run.sh, which wraps
# scripts/benchmark-test.sh (brings up its own Polaris + RustFS test stack).
# Committed baseline numbers must come from PROFILE=release.
BENCH_PROFILE  ?= release
BENCH_SUITES   ?=
BENCH_LOG_DIR  ?= /tmp/sqe-bench-logs
TRINO_MEMORY   ?= 8g
BENCH_RUN      := scripts/benchmark-make-run.sh
BENCH_ENV       = PROFILE=$(BENCH_PROFILE) BENCH_LOG_DIR=$(BENCH_LOG_DIR)

# `make bench` runs quickstart/engine-bench (github.com/firfircelik/engine-bench)
# with the setup of its "150M rows under a 4.5 GiB cap" write-up: 150M rows,
# 3 reps, 3g and 8 threads per engine, a 4.5 GiB process-tree watchdog, SQE x3
# next to DuckDB, Polars and Spark. Polars is expected to be killed on the
# window query at 150M, so this target does not assert that every run finished;
# `make bench-smoke` (10M, no Spark) does.
BENCH_ROWS_M   ?= 150
BENCH_REPS     ?= 3
BENCH_SPARK    ?= 1
BENCH_ENGINES  ?=
BENCH_STORAGE  ?= local

.PHONY: help all all_trino docs-and-image check check-server dev dev-fast release rustbook ebook latest \
        ebook-pdf ebook-epub ebook-html bench bench-smoke \
        benchmark-charts test coverage test-sqlite test-dbt test-access-control test-access-control-spark \
        test-integration test-distributed test-integration-down \
        audit audit-advisories deps-check lock-maintenance dbt-sqe-lock metrics-layering-check alerts-test \
        audit-deny audit-licenses \
        benchmark_all benchmark_all_trino \
        clippy lint fmt fmt-check pre-commit pre-commit-all clean clean-rust clean-rustbook \
        clean-ebook clean-benchmark-charts clean-images check-tools maintain \
        build build-sqe sbom sbom-sqe sqe-config images \
        login buildx-builder push push-sqe leak-scan leaks mirror-github

# ── Default target ────────────────────────────────────────────────────────
help:
	@echo "SQE build targets:"
	@echo ""
	@echo "  Code:"
	@echo "    make check        Type-check all targets without linking (fastest full feedback)"
	@echo "    make check-server Type-check sqe-server only; the fast inner loop"
	@echo "    make dev          Debug build of sqe-cli + sqe-server (fast compile)"
	@echo "    make dev-fast     Same, with nightly parallel frontend + cranelift (~2x"
	@echo "                      faster warm; needs rustup toolchain install nightly)"
	@echo "    make release      Release build of sqe-cli + sqe-server (LTO, optimised)"
	@echo "    make test         cargo test --workspace"
	@echo "    make coverage     Line coverage of make test via cargo-llvm-cov -> target/coverage/lcov.info"
	@echo "    make test-sqlite  The test-sqlite tests of sqe-coordinator and sqe-write (own feature set)"
	@echo "    make test-dbt     The dbt-sqe adapter pytest suite (venv under target/)"
	@echo "    make test-integration     Integration suite vs the Polaris + RustFS test stack"
	@echo "                              (local gate: no CI equivalent, see issue #387)"
	@echo "                              Knob: FILTER=test_ctas_roundtrip to run one test"
	@echo "                              FILTER=trino_cli runs the official trino-cli golden case"
	@echo "    make test-distributed     The same suite with coordinator + 2 workers"
	@echo "    make test-integration-down  Tear the integration stack back down"
	@echo "    make test-access-control  Ranger/Polaris access-control e2e (brings up the Ranger stack)"
	@echo "    make test-access-control-spark  the same gates asserted through Spark (adds a JVM per query)"
	@echo "    make clippy       cargo clippy --all-targets -- -D warnings"
	@echo "    make fmt          cargo fmt --all"
	@echo "    make fmt-check    cargo fmt --all --check"
	@echo "    make pre-commit   commit hooks on staged files: gitleaks, rustfmt ratchet, supply chain, shellcheck"
	@echo "    make pre-commit-all  every hook on every file, clippy included"
	@echo "    make lint         clippy on the whole workspace (pre-push lints changed crates only)"
	@echo ""
	@echo "  Supply chain:"
	@echo "    make audit        cargo audit + cargo deny check (advisories, bans, sources)"
	@echo "    make audit-advisories  cargo audit only (RUSTSEC advisory scan)"
	@echo "    make audit-deny   cargo deny check only (advisories, bans, sources)"
	@echo "    make audit-licenses    cargo deny check licenses (needs a [licenses] allow list)"
	@echo ""
	@echo "  Benchmarks (bring up their own Polaris + RustFS stack):"
	@echo "    make bench             engine-bench: SQE vs DuckDB, Polars, Spark at 150M rows,"
	@echo "                           4.5 GiB cap (~1 h; knobs BENCH_ROWS_M BENCH_REPS BENCH_SPARK BENCH_ENGINES BENCH_STORAGE)"
	@echo "    make bench-smoke       engine-bench at 10M rows without Spark, asserts every run + answer"
	@echo "    make benchmark_sf0.1   All suites at SF0.1 (fast smoke)"
	@echo "    make benchmark_sf1     All suites at SF1"
	@echo "    make benchmark_sf10    All suites at SF10 (heavy)"
	@echo "    make benchmark_all     SF0.1 + SF1 + SF10, in that order"
	@echo "    Append _trino to any of them to also compare results against Trino,"
	@echo "    e.g. make benchmark_sf1_trino"
	@echo "    Knobs: BENCH_SUITES=\"tpch ssb\" (default: all suites)"
	@echo "           BENCH_PROFILE=dev-release (default release; baselines need release)"
	@echo "           TRINO_MEMORY=$(TRINO_MEMORY) (comparison mode only)"
	@echo "           BENCH_LOG_DIR=$(BENCH_LOG_DIR)"
	@echo ""
	@echo "  Documentation:"
	@echo "    make rustbook         Build the mdbook (HTML) at $(BOOK_OUT)"
	@echo "    make ebook            Build the ebook (PDF + EPUB) under $(EBOOK_DIR)/build"
	@echo "    make ebook-pdf        Build only the PDF"
	@echo "    make ebook-epub       Build only the EPUB"
	@echo "    make ebook-html       Build a self-contained HTML version"
	@echo "    make benchmark-charts Re-render docs/evidence/benchmark/charts/ from benchmarks/results/*.json"
	@echo ""
	@echo "  Container image:"
	@echo "    make build        Local single-arch image ($(SQE_IMAGE):$(IMAGE_TAG)) from $(SQE_DOCKERFILE)"
	@echo "    make sbom         CycloneDX SBOM of the built image -> $(SBOM_DIR)/sqe-$(DATE).json"
	@echo "    make sqe-config   Stage $(CONFIG_SRC_DIR)/*/sqe.toml -> $(CONFIG_OUT_DIR)/"
	@echo "    make images       build + sbom + sqe-config"
	@echo "    make login        docker login to $(REGISTRY_HOST) (creds from ./.env or env)"
	@echo "    make push         Multi-arch buildx build + push ($(PUSH_SQE):$(IMAGE_TAG); :latest comes from make latest)"
	@echo "    make latest       Cross-compile amd64 + arm64, push multi-arch :latest (DRY_RUN=1 to only build)"
	@echo ""
	@echo "  Combined:"
	@echo "    make all          audit + test + image build + benchmark_all (hours, not minutes:"
	@echo "                      full image compile then SF0.1+SF1+SF10 over all suites)"
	@echo "    make all_trino    Same, with the SQE-vs-Trino comparison on"
	@echo "    make docs-and-image  dev build + rustbook + ebook + image build + sbom"
	@echo ""
	@echo "  Cleanup:"
	@echo "    make clean        Remove all build artefacts (cargo + book + ebook)"
	@echo "    make clean-rust   cargo clean"
	@echo "    make clean-rustbook  Remove $(BOOK_OUT)"
	@echo "    make clean-ebook  Remove $(EBOOK_DIR)/build"
	@echo "    make clean-images Remove $(CONFIG_OUT_DIR) staged configs"
	@echo "    make maintain     Incremental cache trim: cargo-sweep stale target/"
	@echo "                      artifacts, prune docker build cache, sweep /tmp logs"
	@echo ""
	@echo "  Diagnostics:"
	@echo "    make check-tools  Verify cargo / mdbook / pandoc / d2 / mmdc are present"
	@echo "    make leak-scan    Scan docs/site for account ids, internal hosts and user names (gitleaks covers secrets)"
	@echo "    make leaks        Scan the whole tree: internal hosts/paths/names, home paths, AWS accounts, credentials"
	@echo "    make mirror-github  Dry-run the GitHub mirror (PUSH=1 pushes main + tags, messages scrubbed)"

# `all` is the full gate: supply chain, unit tests, the deployable image, then
# the benchmark sweep. `all_trino` is the same with SQE-vs-Trino comparison on.
# The previous meaning of `all` (docs + image) lives on as `docs-and-image`.
# Steps are recipe lines, not prerequisites, so they stay ordered under `-j`:
# the benchmark stack owns fixed ports and must not overlap with anything.
# This is a long gate, not a quick check: `build` compiles the server image and
# the benchmark step cargo-builds sqe-bench/sqe-coordinator separately, then
# sweeps three scale factors. For a fast pre-push loop use `make audit test`.
all:
	$(MAKE) audit
	$(MAKE) test
	$(MAKE) build
	$(MAKE) benchmark_all

all_trino:
	$(MAKE) audit
	$(MAKE) test
	$(MAKE) build
	$(MAKE) benchmark_all_trino

docs-and-image: dev rustbook ebook build sbom

# ── Code: cargo builds ────────────────────────────────────────────────────
check:
	$(CARGO) check --workspace --all-targets --exclude sqe-cli
	$(CARGO) check --package sqe-cli --all-targets --no-default-features

# Fast inner loop: type-check the server binary only, with the same feature set
# `make dev` uses (so it does not fork a second copy of the dependency graph in
# target/). ~1.5 min end to end after touching a crate near the bottom of the
# graph, versus ~2-3 min for the real build plus link.
check-server:
	$(CARGO) check --no-default-features --bin $(BIN_SERVER)

dev:
	@echo "==> Building debug binaries ($(BIN_CLI), $(BIN_SERVER))"
	$(CARGO) build --no-default-features --bin $(BIN_CLI) --bin $(BIN_SERVER)
	@echo ""
	@echo "Binaries:"
	@ls -lh $(DEBUG_BIN)/$(BIN_CLI) $(DEBUG_BIN)/$(BIN_SERVER)

# Opt-in speed loop: nightly parallel frontend (-Zthreads) plus cranelift for
# the workspace crates. Measured 2026-10-19: `sqe-core` edit -> sqe-server is
# 31-36s instead of 1m18 (warm) and 2m41 instead of 4m11 (cold). Writes to
# target/fast, so it does not invalidate the stable cache. Never ship or
# benchmark these binaries; `make dev` remains the reference build.
dev-fast:
	@echo "==> Building $(BIN_SERVER) with the fast (nightly + cranelift) loop"
	./scripts/dev-fast.sh
	@echo ""
	@echo "Binary (cranelift, do not ship or benchmark):"
	@ls -lh target/fast/debug/$(BIN_SERVER)

release:
	@echo "==> Building release binaries ($(BIN_CLI), $(BIN_SERVER))"
	$(CARGO) build --release --no-default-features --bin $(BIN_CLI) --bin $(BIN_SERVER)
	@echo ""
	@echo "Binaries:"
	@ls -lh $(RELEASE_BIN)/$(BIN_CLI) $(RELEASE_BIN)/$(BIN_SERVER)

# Depends on `release` so the bench never times a binary older than the tree
# (a no-op when it is current). run.sh writes quickstart/engine-bench/OUTPUT.md.
bench: release
	cd quickstart/engine-bench && SIZE=$(BENCH_ROWS_M) REPS=$(BENCH_REPS) WITH_SPARK=$(BENCH_SPARK) STORAGE=$(BENCH_STORAGE) \
	  $(if $(BENCH_ENGINES),ENGINES=$(BENCH_ENGINES)) ./run.sh

bench-smoke: release
	cd quickstart/engine-bench && SIZE=10 REPS=3 WITH_SPARK=0 ./run.sh --check

# 32 MiB test-thread stacks, as CI runs them (AIKIDO_RUST_MIN_STACK in
# .gitlab-ci.yml). Rust's 2 MiB default is too small for some debug-build
# tests, and a stack overflow aborts the whole test binary, not one test.
UNIT_RUST_MIN_STACK ?= 33554432

test:
	@echo "==> Running unit tests"
	RUST_MIN_STACK=$(UNIT_RUST_MIN_STACK) $(CARGO) test --workspace --exclude sqe-cli
	RUST_MIN_STACK=$(UNIT_RUST_MIN_STACK) $(CARGO) test --package sqe-cli --no-default-features

# Line coverage of the same two runs as `test`. Needs cargo-llvm-cov.
# Writes target/coverage/lcov.info and prints a per-file summary.
COVERAGE_IGNORE ?= (vendor/|/tests/|workspace-hack|xtask)
coverage:
	@echo "==> Running unit tests under coverage"
	CARGO_BUILD_RUSTC_WRAPPER=env RUST_MIN_STACK=$(UNIT_RUST_MIN_STACK) $(CARGO) llvm-cov --no-report --workspace --exclude sqe-cli
	CARGO_BUILD_RUSTC_WRAPPER=env RUST_MIN_STACK=$(UNIT_RUST_MIN_STACK) $(CARGO) llvm-cov --no-report --package sqe-cli --no-default-features
	@mkdir -p target/coverage
	CARGO_BUILD_RUSTC_WRAPPER=env $(CARGO) llvm-cov report --lcov --output-path target/coverage/lcov.info --ignore-filename-regex '$(COVERAGE_IGNORE)'
	CARGO_BUILD_RUSTC_WRAPPER=env $(CARGO) llvm-cov report --summary-only --ignore-filename-regex '$(COVERAGE_IGNORE)'

# The `test-sqlite` tests (maintenance lease/scheduler/log, runtime catalog,
# the committing write_handler tests, rewrite conflict) drive a real in-process
# SQLite catalog. They need the `test-sqlite` feature, which `make test` does
# not set, so they are a separate run with its own feature set and dependency
# graph. Only `-p` crates that declare the feature; the non-ignored tests run.
test-sqlite:
	@echo "==> Running test-sqlite tests (sqe-coordinator, sqe-write)"
	RUST_MIN_STACK=$(UNIT_RUST_MIN_STACK) $(CARGO) test -p sqe-coordinator -p sqe-write \
		--features sqe-coordinator/test-sqlite,sqe-write/test-sqlite

# The dbt-sqe adapter's pytest suite (no SQE server, no Docker). Installs the
# hash-pinned lock into a venv under target/ so it stays out of the system
# Python. DBT_PYTEST pins the one tool the lock does not carry.
DBT_VENV   ?= target/dbt-sqe-venv
DBT_PYTEST ?= pytest==8.3.4

test-dbt:
	@echo "==> Running dbt-sqe adapter tests"
	python3 -m venv $(DBT_VENV)
	$(DBT_VENV)/bin/pip install --quiet --require-hashes -r adapters/dbt-sqe/requirements-lock.txt
	$(DBT_VENV)/bin/pip install --quiet --no-deps -e adapters/dbt-sqe
	$(DBT_VENV)/bin/pip install --quiet $(DBT_PYTEST)
	$(DBT_VENV)/bin/python -m pytest adapters/dbt-sqe/tests

# ── Integration suites (LOCAL ONLY — see issue #387) ──────────────────────
# The `integration-test` and `distributed-smoke` CI jobs are gone: they needed a
# privileged docker:dind sidecar the shared runners do not provide, so they never
# executed SQE code. These targets are the gate now. Run them before merging
# anything that touches the read or write path.
#
#   make test-integration                             full suite (Polaris + RustFS)
#   make test-integration FILTER=test_ctas_roundtrip   one test by substring
#   make test-integration FILTER=hive_external         Hive external tables on real RustFS
#   make test-integration FILTER=trino_cli             official trino-cli against the Trino
#                                                     endpoint, output diffed against goldens
#                                                     (needs `trino` or `trino-cli` on PATH,
#                                                     or TRINO_CLI=/path; skips otherwise)
#   make test-integration GROUP=polaris                only the tests that declare
#                                                     `#[ignore = "needs:polaris"]`
#                                                     (cargo xtask test-groups lists
#                                                     the groups and their counts)
#   make test-distributed                             coordinator + 2 workers
#   make test-distributed GROUP=polaris+workers        only the tests that need workers
#   make test-integration-down                        tear the stack back down
#
# Every `#[ignore]` in the workspace names the stack it needs (finding 807);
# `cargo xtask test-groups --check` in CI rejects a bare one. GROUP is matched
# by exact test name, so a group runs the same set on every machine.
#
# Distributed failure paths (finding 411) are part of the default suite:
# tests/it/distributed_failure_e2e.rs drives in-process chaos workers, so
# `make test-integration` (or FILTER=distributed_failure_e2e) is the gate for
# changes under distributed_scan.rs, scheduler.rs, worker_registry.rs and
# streaming.rs. No external worker process is needed for those six cases.
#
# RUST_MIN_STACK is 32 MiB here, deliberately NOT the 8 MiB the script defaults
# to (which mirrors production WORKER_STACK_BYTES). An unfiltered run passes
# `--ignored`, which force-runs the write e2e suites, and those SIGABRT below
# 32 MiB. 32 MiB is what every other coordinator suite in the repo uses.
IT_RUST_MIN_STACK ?= 33554432
FILTER            ?=
GROUP             ?=

test-integration:
	@echo "==> Integration suite (stack: docker-compose.test.yml)"
	@scripts/integration-preflight.sh
	@GROUP=$(GROUP) RUST_MIN_STACK=$(IT_RUST_MIN_STACK) scripts/integration-test.sh $(FILTER)

test-distributed:
	@echo "==> Distributed suite (stack: test.yml + distributed.yml overlay)"
	@scripts/integration-preflight.sh --distributed
	@GROUP=$(GROUP) DISTRIBUTED=1 RUST_MIN_STACK=$(IT_RUST_MIN_STACK) scripts/integration-test.sh $(FILTER)

# The suites leave their stack up on purpose: bootstrap is idempotent, so a
# rerun skips the 30-60s bring-up. Add `-v` by hand for a volume-clean slate.
test-integration-down:
	@echo "==> Tearing down the integration stack"
	-@docker compose -f docker-compose.test.yml -f docker-compose.distributed.yml down

# ── Access-control e2e (Polaris + Ranger + Keycloak) ──────────────────────
# Brings up a subset of quickstart/polaris-ranger-keycloak and runs the Rust
# access-control suite against it. Ranger Admin's first boot takes 2-4 minutes.
test-access-control:
	@scripts/access-control-test.sh

# ── Spark access-control parity (Polaris + Ranger + Keycloak + Spark) ─────
# Separate from test-access-control on purpose: that target deliberately excludes
# `spark` and `data-seed` from its dependency chain, which is what keeps it fast.
# Every assertion here starts a JVM.
test-access-control-spark:
	@scripts/spark-access-control-test.sh
# ── Supply chain: advisories, bans, sources ───────────────────────────────
# No extra flags: the ignore lists live in .cargo/audit.toml and deny.toml and
# deliberately differ (see the note at the top of deny.toml).
audit: audit-advisories audit-deny

audit-advisories:
	@command -v cargo-audit >/dev/null 2>&1 || \
		{ echo "cargo-audit not found. Install with: cargo install cargo-audit"; exit 1; }
	@echo "==> cargo audit (RUSTSEC advisories)"
	$(CARGO) audit

# License checking is deliberately NOT part of `audit`: deny.toml has no
# [licenses] section, and cargo-deny >= 0.16 rejects every license that is not
# explicitly allowed -- so `cargo deny check licenses` fails on MIT and
# Apache-2.0 today. `make audit-licenses` runs it for whoever adds that policy.
deps-check:  ## Unused-dependency gate (cargo-machete)
	@command -v cargo-machete >/dev/null 2>&1 || \
		{ echo "cargo-machete not found. Install with: cargo install cargo-machete --locked"; exit 1; }
	@echo "==> cargo machete (unused dependencies)"
	$(CARGO) machete --with-metadata crates/sqe-*

# Replaces Renovate's lock-file maintenance, which is off in renovate.json:
# Renovate rewrites Cargo.lock but never regenerates crates/workspace-hack,
# so every one of its lock MRs failed aikido-rust-extra's
# `cargo hakari generate --diff` drift check. Run this on a branch, then the
# usual gate, then open an MR.
lock-maintenance:  ## Refresh Cargo.lock within semver bounds and regenerate the workspace-hack
	@command -v cargo-hakari >/dev/null 2>&1 || \
		{ echo "cargo-hakari not found. Install with: cargo install cargo-hakari --locked"; exit 1; }
	$(CARGO) update
	$(CARGO) hakari generate
	$(CARGO) hakari generate --diff
	$(CARGO) metadata --locked --format-version 1 >/dev/null
	@echo "==> Cargo.lock refreshed, workspace-hack in sync"

# Renovate is off for this lock too (renovate.json): pip_requirements edited
# pins in place with stale hashes, and pip-compile cannot read a setup.cfg
# source. The output is deleted first because uv copies hashes from an
# existing output for any version it keeps. --exclude-newer is the 7-day
# release-age floor every Renovate rule carries.
DBT_SQE_LOCK_CUTOFF := $(shell date -v-7d +%Y-%m-%d 2>/dev/null || date -d '7 days ago' +%Y-%m-%d)
dbt-sqe-lock:  ## Regenerate adapters/dbt-sqe/requirements-lock.txt (hashed, 7-day release-age floor)
	cd adapters/dbt-sqe && rm -f requirements-lock.txt && \
		uv pip compile --no-config --python-version=3.11 --generate-hashes \
			--exclude-newer $(DBT_SQE_LOCK_CUTOFF) \
			--custom-compile-command "make dbt-sqe-lock" \
			--output-file=requirements-lock.txt setup.cfg

metrics-layering-check:  ## Only runtime crates may link the full sqe-metrics crate
	@bad=$$(grep -l 'path = "../sqe-metrics" }' crates/*/Cargo.toml | grep -vE 'sqe-(coordinator|server|worker|lineage)/'); \
	if [ -n "$$bad" ]; then echo "full sqe-metrics linked by a library crate (use sqe-metrics-core):"; echo "$$bad"; exit 1; fi
	@echo "==> metrics layering ok"

# promtool from the Prometheus image, so no local install is needed. Bump the
# tag with the Prometheus version you run.
PROMTOOL_IMAGE ?= prom/prometheus:v3.5.0
alerts-test:  ## Check deploy/observability/alerts.yml and run its promtool unit tests (needs Docker)
	@docker run --rm -v "$(CURDIR)/deploy/observability:/w:ro" -w /w --entrypoint promtool $(PROMTOOL_IMAGE) check rules alerts.yml
	@docker run --rm -v "$(CURDIR)/deploy/observability:/w:ro" -w /w --entrypoint promtool $(PROMTOOL_IMAGE) test rules alerts.test.yml

check-advisory-ignores:  ## Every ignored advisory (deny.toml, .cargo/audit.toml, .grype.yaml) has an owner and an unexpired review date
	@test -n "$(AIKIDO_SHARED_HOME)" || { echo "Set AIKIDO_SHARED_HOME to an Aikido checkout"; exit 1; }
	@python3 "$(AIKIDO_SHARED_HOME)/scripts/check-advisory-ignores.py"

dast:  ## DAST baseline: OWASP ZAP against a local sqe-server's HTTP listener (needs Docker; local gate)
	@scripts/dast-baseline.sh

check-test-layout:  ## One integration-test binary per crate (tests/it/main.rs); each extra tests/*.rs relinks DataFusion
	@scripts/check-test-layout.sh

check-budgets:  ## Size and structure budgets (.config/budgets.json): first-party edges, Cargo.lock size
	@$(CARGO) xtask budgets --check

audit-deny:
	@command -v cargo-deny >/dev/null 2>&1 || \
		{ echo "cargo-deny not found. Install with: cargo install cargo-deny"; exit 1; }
	@echo "==> cargo deny check (advisories, bans, sources)"
	$(CARGO) deny check advisories bans sources

audit-licenses:
	@command -v cargo-deny >/dev/null 2>&1 || \
		{ echo "cargo-deny not found. Install with: cargo install cargo-deny"; exit 1; }
	@echo "==> cargo deny check licenses (needs a [licenses] allow list in deny.toml)"
	$(CARGO) deny check licenses

# ── Benchmarks ────────────────────────────────────────────────────────────
# One suite sweep per scale factor; the _trino variants add --compare-trino
# and fail the run if a Trino outage silently skipped any comparison.
# `make benchmark_sf<scale>` / `make benchmark_sf<scale>_trino`. The `_trino`
# rule must come first: GNU make 3.81 (macOS) takes the first matching
# pattern, not the shortest stem, and would run scale `1_trino`.
benchmark_sf%_trino:
	@$(BENCH_ENV) TRINO_MEMORY=$(TRINO_MEMORY) $(BENCH_RUN) $* --compare-trino $(BENCH_SUITES)

benchmark_sf%:
	@$(BENCH_ENV) $(BENCH_RUN) $* $(BENCH_SUITES)

benchmark_all:
	@$(BENCH_ENV) $(BENCH_RUN) 0.1 $(BENCH_SUITES)
	@$(BENCH_ENV) $(BENCH_RUN) 1 $(BENCH_SUITES)
	@$(BENCH_ENV) $(BENCH_RUN) 10 $(BENCH_SUITES)

benchmark_all_trino:
	@$(BENCH_ENV) TRINO_MEMORY=$(TRINO_MEMORY) $(BENCH_RUN) 0.1 --compare-trino $(BENCH_SUITES)
	@$(BENCH_ENV) TRINO_MEMORY=$(TRINO_MEMORY) $(BENCH_RUN) 1 --compare-trino $(BENCH_SUITES)
	@$(BENCH_ENV) TRINO_MEMORY=$(TRINO_MEMORY) $(BENCH_RUN) 10 --compare-trino $(BENCH_SUITES)

clippy:
	@echo "==> Running clippy"
	$(CARGO) clippy --all-targets --all-features -- -D warnings

fmt:
	@echo "==> Formatting code"
	$(CARGO) fmt --all

fmt-check:
	@echo "==> Checking formatting"
	$(CARGO) fmt --all --check

# The hooks in .pre-commit-config.yaml: gitleaks (Aikido aikido-secret-scan
# analog), file hygiene, a rustfmt ratchet, supply-chain checks on dependency
# changes, shellcheck, and clippy on the changed crates at pre-push.
# Requires `pre-commit` on PATH (`pipx install pre-commit` / `brew install pre-commit`).
pre-commit:
	@echo "==> Running pre-commit hooks"
	pre-commit run

pre-commit-all:
	@echo "==> Running every pre-commit hook on every file"
	pre-commit run --all-files
	$(MAKE) lint

# Clippy on the whole workspace with the pre-push hook's feature sets. The
# hook itself lints only the crates the branch changed; run this before a
# change that moves an API other crates use.
lint:
	scripts/pre-commit-hook.sh clippy-all

# ── Container image: build / SBOM / config / push ─────────────────────────
# Build context is the repo root (the Dockerfile COPYs Cargo.toml, crates/,
# vendor/, xtask/ relative to it). `build` loads a single-arch image into the
# local docker store so you can `docker run` / scan it immediately.
build: build-sqe sqe-config  ## Local image build + staged configs

build-sqe:
	@echo "==> Building $(SQE_IMAGE):$(IMAGE_TAG) from $(SQE_DOCKERFILE)"
	$(DOCKER) build $(SQE_BUILD_ARGS) -t $(SQE_IMAGE):$(IMAGE_TAG) -f $(SQE_DOCKERFILE) .

# SBOM scans the freshly built local image (hence the build dependency) so the
# component list always matches what was just produced. Needs `syft` on PATH.
sbom: sbom-sqe

sbom-sqe: build-sqe
	@mkdir -p $(SBOM_DIR)
	@echo "==> SBOM -> $(SBOM_DIR)/sqe-$(DATE).json"
	syft docker:$(SQE_IMAGE):$(IMAGE_TAG) -o cyclonedx-json=$(SBOM_DIR)/sqe-$(DATE).json

# Stage deployable configs: copy every quickstart/*/sqe.toml into
# $(CONFIG_OUT_DIR)/<scenario>.toml and record the image ref they pair with.
sqe-config:
	@mkdir -p $(CONFIG_OUT_DIR)
	@for cfg in $(CONFIG_SRC_DIR)/*/sqe.toml; do \
		[ -f "$$cfg" ] || continue; \
		scenario=$$(basename $$(dirname $$cfg)); \
		cp "$$cfg" "$(CONFIG_OUT_DIR)/$$scenario.toml"; \
		echo "  staged $$scenario.toml"; \
	done
	@echo "$(PUSH_SQE):$(IMAGE_TAG)" > $(CONFIG_OUT_DIR)/IMAGE
	@echo "==> configs -> $(CONFIG_OUT_DIR)/ (pairs with $(PUSH_SQE):$(IMAGE_TAG))"

images: build-sqe sbom-sqe sqe-config  ## Local image + SBOM + staged configs

# ── Container image: push (multi-arch, production) ─────────────────────────
# `make login` once per session, then `make push`. Credentials are read from
# ./.env (gitignored) if present, else from REGISTRY_USER / REGISTRY_PASSWORD
# in the environment. They are never stored in this file.
login:
	@set -a; [ -f .env ] && . ./.env || true; set +a; \
		test -n "$$REGISTRY_USER" -a -n "$$REGISTRY_PASSWORD" || \
			{ echo "set REGISTRY_USER and REGISTRY_PASSWORD (in ./.env or the environment)"; exit 1; }; \
		printf '%s' "$$REGISTRY_PASSWORD" | $(DOCKER) login $(REGISTRY_HOST) -u "$$REGISTRY_USER" --password-stdin

# Ensure a docker-container-driver buildx builder exists (the default `docker`
# driver can't emit multi-platform manifest lists). Idempotent.
buildx-builder:
	@$(DOCKER) buildx inspect $(BUILDX_BUILDER) >/dev/null 2>&1 || \
		$(DOCKER) buildx create --name $(BUILDX_BUILDER) --driver docker-container --bootstrap >/dev/null

# buildx builds-and-pushes the multi-arch manifest list in one step (it does
# NOT depend on the local build-sqe; depending on it would compile twice).
push: push-sqe  ## Multi-arch build + push (run `make login` first)

# Multi-arch `:latest` from HEAD on main, to chameleon/sqlengine/sqe and
# chameleon/sqe. Cross-compiles both architectures natively with
# cargo-zigbuild and packages them with Dockerfile.ci, so neither runs under
# QEMU. Release tags no longer write `:latest`; this target does.
latest:  ## Cross-build amd64 + arm64 and push a multi-arch :latest (make login first)
	scripts/push-latest.sh

push-sqe: buildx-builder
	@echo "==> buildx push $(PUSH_SQE):$(IMAGE_TAG) [$(PLATFORMS)]"
	$(DOCKER) buildx build $(SQE_BUILD_ARGS) --builder $(BUILDX_BUILDER) --platform $(PLATFORMS) \
		-t $(PUSH_SQE):$(IMAGE_TAG) \
		-f $(SQE_DOCKERFILE) --push .

# ── Docs: rust book (mdbook) ──────────────────────────────────────────────
rustbook:
	@echo "==> Building rust book (mdbook) -> $(BOOK_OUT)"
	cd $(BOOK_DIR) && $(MDBOOK) build
	@echo ""
	@echo "Open: $(BOOK_OUT)/index.html"

# ── Docs: ebook (pandoc) ──────────────────────────────────────────────────
# Delegate to docs/site/ebook/Makefile; it owns the PDF / EPUB / HTML pipeline.
ebook:
	@echo "==> Building ebook (PDF + EPUB)"
	$(MAKE) -C $(EBOOK_DIR) all

ebook-pdf:
	@echo "==> Building ebook PDF"
	$(MAKE) -C $(EBOOK_DIR) pdf

ebook-epub:
	@echo "==> Building ebook EPUB"
	$(MAKE) -C $(EBOOK_DIR) epub

ebook-html:
	@echo "==> Building ebook HTML"
	$(MAKE) -C $(EBOOK_DIR) html

# ── Docs: benchmark history charts ────────────────────────────────────────
# Walks benchmarks/results/*.json and re-renders docs/evidence/benchmark/charts/.
# Needs matplotlib in a Python venv. The script self-tests for matplotlib
# and prints how to set it up if missing.
BENCH_PY ?= /tmp/sqe-bench-env/bin/python3

benchmark-charts:
	@if [ ! -x "$(BENCH_PY)" ]; then \
		echo "Python venv with matplotlib not found at $(BENCH_PY)."; \
		echo "Set it up once with:"; \
		echo "  uv venv /tmp/sqe-bench-env && uv pip install --python $(BENCH_PY) matplotlib"; \
		echo "Then re-run \`make benchmark-charts\`."; \
		exit 1; \
	fi
	@echo "==> Rendering benchmark charts -> docs/evidence/benchmark/charts/"
	$(BENCH_PY) scripts/render-benchmark-charts.py

# ── Cleanup ───────────────────────────────────────────────────────────────
clean: clean-rust clean-rustbook clean-ebook clean-benchmark-charts clean-images

maintain:
	@./scripts/dev-maintenance.sh

clean-rust:
	@echo "==> cargo clean"
	$(CARGO) clean

clean-rustbook:
	@echo "==> Removing $(BOOK_OUT)"
	rm -rf $(BOOK_OUT)

# The ebook builds, rendered diagrams and benchmark charts are COMMITTED
# (published artefacts), so these remove only what git does not track: a
# plain `rm -rf` here deleted 80 tracked files on every `make clean`
# (2026-09-25). Use the ebook's own `make -C docs/site/ebook clean` to wipe
# everything before a full rebuild.
clean-ebook:
	@echo "==> Removing untracked ebook build artefacts"
	git clean -fdx -- $(EBOOK_DIR)/build $(EBOOK_DIR)/diagrams/rendered

clean-benchmark-charts:
	@echo "==> Removing untracked files under docs/evidence/benchmark/charts/"
	git clean -fdx -- docs/evidence/benchmark/charts

clean-images:
	@echo "==> Removing $(CONFIG_OUT_DIR)"
	rm -rf $(CONFIG_OUT_DIR)

# ── Diagnostics ───────────────────────────────────────────────────────────
check-tools:
	@echo "==> Checking required tools"
	@for tool in cargo rustc pre-commit cargo-audit cargo-deny cargo-hakari cargo-machete mdbook mdbook-mermaid pandoc d2 mmdc; do \
		if command -v $$tool >/dev/null 2>&1; then \
			printf "  [ok]  %-18s %s\n" "$$tool" "$$(command -v $$tool)"; \
		else \
			printf "  [MISSING] %-15s install before running the relevant target\n" "$$tool"; \
		fi; \
	done
	@echo ""
	@echo "  audit needs:     cargo-audit, cargo-deny"
	@echo "  pre-commit needs: pre-commit, cargo-audit, cargo-deny, cargo-hakari, cargo-machete"
	@echo "  rustbook needs:  mdbook, mdbook-mermaid"
	@echo "  ebook needs:     pandoc, pandoc-crossref, d2, mmdc, xelatex (or weasyprint)"
	@echo "  ebook PDF needs: rsvg-convert (librsvg) or cairosvg for SVG -> PDF"

# ── Publish guard: secrets / PII scan ─────────────────────────────────────
leak-scan:
	@echo "==> Scanning docs/site for leaks"
	@bash scripts/leak-scan-site.sh docs/site

# Whole tree, tracked + untracked (not ignored): the repo is mirrored to a
# public GitHub repository, docs/internal included. Private extra patterns go
# in the gitignored .leak-scan-extra (one ERE per line) or $LEAK_SCAN_EXTRA.
leaks: leak-scan
	@echo "==> Scanning the repository for internal identifiers and credentials"
	@bash scripts/leak-scan-repo.sh

# Independent Iceberg feature-matrix suite (tests/matrix/README.md). Starts a throwaway
# catalog, object store and the SQE image, runs the black-box suite, and always tears
# the stack down; the target's exit code is the suite's. SQE_IMAGE is required and must
# be given on the command line (the Makefile's own SQE_IMAGE is the build name, so an
# exported variable would be ignored).
#   make matrix-suite SQE_IMAGE=<image>      reports land in target/matrix-suite/
.PHONY: matrix-suite matrix-export
MATRIX_PYTHON ?= python3
matrix-suite:
	@test "$(origin SQE_IMAGE)" = "command line" || { echo "SQE_IMAGE is required on the command line, e.g. make matrix-suite SQE_IMAGE=<image>"; exit 2; }
	@export SQE_IMAGE="$(SQE_IMAGE)"; \
	tests/matrix/docker/start-sqe.sh || { rc=$$?; tests/matrix/docker/stop-sqe.sh; exit $$rc; }; \
	$(MATRIX_PYTHON) tests/matrix/sqe_feature_tests.py --out target/matrix-suite $(MATRIX_ARGS); rc=$$?; \
	tests/matrix/docker/stop-sqe.sh; \
	exit $$rc

# SQE's claimed matrix levels in the upstream engine-file shape, verified first
# against the rubric. Writes target/matrix-export/sqe.json.
matrix-export:
	$(MATRIX_PYTHON) tests/matrix/export_upstream.py --check
	$(MATRIX_PYTHON) tests/matrix/export_upstream.py --out target/matrix-export/sqe.json

# GitHub mirror: main + tags with the internal host and group path rewritten
# out of commit messages (deterministic, so pushes stay fast-forwards).
# `make mirror-github` is a dry run; PUSH=1 pushes after `make leaks` passes.
mirror-github:
	@if [ "$(PUSH)" = "1" ]; then $(MAKE) --no-print-directory leaks && bash scripts/mirror-github.sh --push; \
	else bash scripts/mirror-github.sh; fi
