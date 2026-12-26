# NilDB build. RocksDB comes from Homebrew (brew install rocksdb); grocksdb links
# against it through cgo, so every go command needs these flags.
BREW_PREFIX ?= $(shell brew --prefix 2>/dev/null || echo /opt/homebrew)
export CGO_ENABLED = 1
export CGO_CFLAGS  = -I$(BREW_PREFIX)/include
export CGO_LDFLAGS = -L$(BREW_PREFIX)/lib
GO ?= go
PKG := ./...

.PHONY: all build test test-race vet fmt tidy rocksmoke run clean deps

all: build

deps:
	brew install go rocksdb

build:
	$(GO) build -o bin/nildb ./cmd/nildb

rocksmoke:
	$(GO) build -o bin/rocksmoke ./cmd/rocksmoke && ./bin/rocksmoke

test:
	$(GO) test $(PKG)

test-race:
	$(GO) test -race $(PKG)

vet:
	$(GO) vet $(PKG)

fmt:
	gofmt -l -w .

tidy:
	$(GO) mod tidy

run: build
	./bin/nildb --dir ./data --addr 127.0.0.1:6380

# bin and data are symlinks to bin.nosync and data.nosync (see .gitignore),
# so clean empties them instead of deleting the links.
clean:
	rm -rf bin/* data/*

# Zone data (internal/tzdb, design section 6.4). tzdb-update copies the
# zoneinfo.zip and LICENSE of the Go toolchain that $(GO) runs, and writes
# the IANA release named in its lib/time/update.bash and the zip's SHA-256
# into version.go. Files are rewritten in place, not renamed over, so iCloud
# leaves no "name 2" copies.
TZDB_DIR := internal/tzdb
.PHONY: tzdb-update

tzdb-update:
	@goroot=$$($(GO) env GOROOT) && \
	ver=$$(sed -n 's/^DATA=//p' "$$goroot/lib/time/update.bash") && \
	test -n "$$ver" && \
	cp "$$goroot/lib/time/zoneinfo.zip" $(TZDB_DIR)/zoneinfo.zip && \
	lic="$$goroot/LICENSE" && { test -f "$$lic" || lic="$$goroot/../LICENSE"; } && \
	cp "$$lic" $(TZDB_DIR)/LICENSE-go.txt && \
	sum=$$(shasum -a 256 $(TZDB_DIR)/zoneinfo.zip | cut -d' ' -f1) && \
	new=$$(sed -e "s/^const Version = .*/const Version = \"$$ver\"/" \
		-e "s/^const zipSHA256 = .*/const zipSHA256 = \"$$sum\"/" $(TZDB_DIR)/version.go) && \
	printf '%s\n' "$$new" > $(TZDB_DIR)/version.go && \
	echo "tzdb: tzdata $$ver, zoneinfo.zip sha256 $$sum"

# Rust storage engines (docs/design/rust-engines.md). The toolchain comes from
# rustup (brew install rustup; rustup toolchain install stable). CARGO_TARGET_DIR
# is pinned so internal/nilengine finds rust/target/release/libnilengine.a.
CARGO ?= $(shell command -v cargo 2>/dev/null || echo $(BREW_PREFIX)/opt/rustup/bin/cargo)
RUST_DIR := rust
RUST_ENV := PATH="$(dir $(CARGO)):$$PATH" CARGO_TARGET_DIR=$(CURDIR)/$(RUST_DIR)/target
NILENGINE_LIB := $(RUST_DIR)/target/release/libnilengine.a
NILENGINE_PKG := ./internal/nilengine
# A hash of the library in the link flags makes go test relink after rust-build.
NILENGINE_LDFLAGS = -ldflags=-X=github.com/nil68657/nildb/internal/nilengine.libStamp=$$(shasum -a 256 $(NILENGINE_LIB) | cut -c1-16)

.PHONY: rust-build rust-test rust-soak rust-bench nilengine-test nilengine-bench

rust-build:
	cd $(RUST_DIR) && $(RUST_ENV) $(CARGO) build --release -p nilengine-capi

rust-test:
	cd $(RUST_DIR) && $(RUST_ENV) $(CARGO) test --workspace

rust-soak:
	cd $(RUST_DIR) && $(RUST_ENV) NILENGINE_SOAK=24 $(CARGO) test --workspace -- --ignored soak

rust-bench:
	cd $(RUST_DIR) && $(RUST_ENV) $(CARGO) run --release -p nilengine-bench -- \
		--num 2000000 --reads 1000000 --seeks 200000 --mixed-ops 1000000

nilengine-test: rust-build
	$(GO) test -tags nilengine -count=1 $(NILENGINE_LDFLAGS) $(NILENGINE_PKG)

nilengine-bench: rust-build
	$(GO) test -tags nilengine -count=1 -run '^$$' -bench . -benchtime 200000x $(NILENGINE_LDFLAGS) $(NILENGINE_PKG)

# The server on any engine (docs/design/rust-engines.md, phase 2).
# build-engines builds bin/nildb with --engine rocksdb|lsm|btree|pgheap;
# test-engines runs the Go suites once per engine through
# NILDB_TEST_ENGINE; bench-engines runs the end-to-end server benchmark
# (cmd/nildb BenchmarkServer) BENCH_COUNT times per engine.
ENGINES := rocksdb lsm btree pgheap
ENGINE_PKGS ?= ./...
BENCH_COUNT ?= 3
BENCH_OPS ?= 20000x

.PHONY: build-engines test-engines bench-engines

build-engines: rust-build
	$(GO) build -tags nilengine $(NILENGINE_LDFLAGS) -o bin/nildb ./cmd/nildb

test-engines: rust-build
	@for e in $(ENGINES); do \
		echo "== NILDB_TEST_ENGINE=$$e"; \
		NILDB_TEST_ENGINE=$$e $(GO) test -tags nilengine -count=1 $(NILENGINE_LDFLAGS) $(ENGINE_PKGS) || exit 1; \
	done

bench-engines: rust-build
	@for e in $(ENGINES); do \
		echo "== NILDB_TEST_ENGINE=$$e"; \
		NILDB_TEST_ENGINE=$$e $(GO) test -tags nilengine -count=$(BENCH_COUNT) -run '^$$' -bench '^BenchmarkServer$$' \
			-benchtime $(BENCH_OPS) -timeout 60m $(NILENGINE_LDFLAGS) ./cmd/nildb || exit 1; \
	done

# Web console (cmd/nildb-ui). It talks RESP3 to a running server, so it
# works with any engine; run-ui serves it on http://127.0.0.1:8090 for the
# server make run starts.
.PHONY: ui run-ui

ui:
	$(GO) build -o bin/nildb-ui ./cmd/nildb-ui

run-ui: ui
	./bin/nildb-ui --nildb 127.0.0.1:6380 --addr 127.0.0.1:8090

# TSBS cpu-only benchmark (cmd/tsbench, design section 10.3). It talks RESP2
# to a running server; tsbench-run passes TSBENCH_FLAGS, a subcommand and its
# flags, for example TSBENCH_FLAGS='all -label rocksdb' against a server
# started with --enable-debug-commands --rocks-stats on a fresh data
# directory. "all" flushes Redis databases 0 to 3 and drops the tsbs.*,
# tsbs_sweep.* and tsbench.* collections it writes.
TSBENCH_FLAGS ?= all -addr 127.0.0.1:6380 -label rocksdb
.PHONY: tsbench tsbench-run

tsbench:
	$(GO) build -o bin/tsbench ./cmd/tsbench

tsbench-run: tsbench
	./bin/tsbench $(TSBENCH_FLAGS)

# Natural-language queries, phase 1 (docs/research/findings/10-text-to-query.md).
# Free text-to-SQL models as GGUF files, served by llama.cpp's llama-server on
# 127.0.0.1. nlq-model downloads and checks the file NLQ_MODEL names,
# nlq-eval-load fills a running NilDB and an SQLite copy with the evaluation
# data, and nlq-eval asks the model the question set. NLQ_EVAL_FLAGS passes
# extra flags to nlq-eval run, for example -stop-at-fence or -prompt-file.
#
# Models, all Apache-2.0, from mradermacher's GGUF conversions on Hugging Face.
# Sizes and SHA-256 values were read from the Hugging Face API on 2026-10-08.
#   arctic-q4    Arctic-Text2SQL-R1-7B, Q4_K_M, 4,683,074,144 bytes (default)
#   arctic-f16   Arctic-Text2SQL-R1-7B, f16, 15,237,853,792 bytes
#   xiyan7b-q4   XiYanSQL-QwenCoder-7B-2504, Q4_K_M, 4,683,074,368 bytes
#   xiyan14b-q4  XiYanSQL-QwenCoder-14B-2504, Q4_K_M, 8,988,111,168 bytes
#   kwai14b-q4   Kwai-AutoSQL-14B, Q4_K_M, 9,001,753,408 bytes
NLQ_MODEL ?= arctic-q4
NLQ_REPO_arctic-q4 := Arctic-Text2SQL-R1-7B-GGUF
NLQ_FILE_arctic-q4 := Arctic-Text2SQL-R1-7B.Q4_K_M.gguf
NLQ_SHA_arctic-q4 := 9c005244e3ab7fada2c53a9511999f4d22fbbd4f76a4416416a6d41d82702255
NLQ_REPO_arctic-f16 := Arctic-Text2SQL-R1-7B-GGUF
NLQ_FILE_arctic-f16 := Arctic-Text2SQL-R1-7B.f16.gguf
NLQ_SHA_arctic-f16 := 7338fcef9b93acfa544988a7b0d1b8eaac154c024efddf9b5ebff128b1ec7fea
NLQ_REPO_xiyan7b-q4 := XiYanSQL-QwenCoder-7B-2504-GGUF
NLQ_FILE_xiyan7b-q4 := XiYanSQL-QwenCoder-7B-2504.Q4_K_M.gguf
NLQ_SHA_xiyan7b-q4 := 50840d65a753074a670d7929ca0a4b5d633b0a4b435f1a68b4a6fba26c4d18bb
NLQ_REPO_xiyan14b-q4 := XiYanSQL-QwenCoder-14B-2504-GGUF
NLQ_FILE_xiyan14b-q4 := XiYanSQL-QwenCoder-14B-2504.Q4_K_M.gguf
NLQ_SHA_xiyan14b-q4 := 66d323a706751ec29e471bb79385a3e095aa9c66bf4f68a54f12a0637360ef0d
NLQ_REPO_kwai14b-q4 := Kwai-AutoSQL-14B-GGUF
NLQ_FILE_kwai14b-q4 := Kwai-AutoSQL-14B.Q4_K_M.gguf
NLQ_SHA_kwai14b-q4 := 1d1a09453d8f4e8d54bcaf550bd732be6d8350390c26ca002c60265493ff6f7d

ifeq ($(NLQ_SHA_$(NLQ_MODEL)),)
$(error unknown NLQ_MODEL '$(NLQ_MODEL)'; the model list is above nlq-model in the Makefile)
endif

NLQ_MODEL_DIR ?= models
NLQ_GGUF := $(NLQ_MODEL_DIR)/$(NLQ_FILE_$(NLQ_MODEL))
NLQ_GGUF_URL := https://huggingface.co/mradermacher/$(NLQ_REPO_$(NLQ_MODEL))/resolve/main/$(NLQ_FILE_$(NLQ_MODEL))
NLQ_GGUF_SHA256 := $(NLQ_SHA_$(NLQ_MODEL))
NLQ_PORT ?= 8081
NLQ_NILDB ?= 127.0.0.1:6380
NLQ_SQLITE ?= tmp/nlq/shop.db
NLQ_VARIANT ?= think
NLQ_EVAL_FLAGS ?=

.PHONY: nlq-model nlq-serve nlq-eval-load nlq-eval

nlq-model: $(NLQ_GGUF)

$(NLQ_GGUF):
	mkdir -p $(NLQ_MODEL_DIR)
	curl -fL --retry 3 -o $@.part $(NLQ_GGUF_URL)
	echo "$(NLQ_GGUF_SHA256)  $@.part" | shasum -a 256 -c -
	mv $@.part $@

nlq-serve: $(NLQ_GGUF)
	@command -v llama-server >/dev/null || { echo "llama-server not found; install it with: brew install llama.cpp"; exit 1; }
	llama-server -m $(NLQ_GGUF) --host 127.0.0.1 --port $(NLQ_PORT) -c 8192 -ngl 99

nlq-eval-load:
	$(GO) run ./cmd/nlq-eval load -nildb $(NLQ_NILDB) -sqlite $(NLQ_SQLITE)

nlq-eval:
	$(GO) run ./cmd/nlq-eval run -nildb $(NLQ_NILDB) -sqlite $(NLQ_SQLITE) \
		-model-url http://127.0.0.1:$(NLQ_PORT) -variant $(NLQ_VARIANT) -model-tag $(NLQ_MODEL) \
		-out tmp/nlq/results-$(NLQ_MODEL)-$(NLQ_VARIANT).jsonl $(NLQ_EVAL_FLAGS)
