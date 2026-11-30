.PHONY: proto tidy build pki bench testset bench-testset test clean run-client run-node-0 run-node-1 run-node-2 run-node-3

# ── Protobuf ─────────────────────────────────────────────────────────────────
proto:
	@which protoc        >/dev/null 2>&1 || (echo "ERROR: protoc not found. Install it from https://grpc.io/docs/protoc-installation/" && exit 1)
	@which protoc-gen-go >/dev/null 2>&1 || go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@which protoc-gen-go-grpc >/dev/null 2>&1 || go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	mkdir -p internal/pb
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/llmbft.proto
	mv proto/llmbft.pb.go internal/pb/
	mv proto/llmbft_grpc.pb.go internal/pb/

# ── Dependencies ──────────────────────────────────────────────────────────────
tidy:
	go mod tidy

# ── Build ─────────────────────────────────────────────────────────────────────
build: tidy
	go build -o bin/pbft-node ./cmd/node
	go build -o bin/pbft-client ./cmd/client
	go build -o bin/bench ./cmd/bench
	go build -o bin/analyze ./cmd/analyze
	go build -o bin/testgen ./cmd/testgen

# ── PKI: every node's and client's key pair (see pki: in the config) ─────────
# Adds missing key pairs and keeps existing ones; FORCE=1 regenerates the whole PKI.
FORCE ?=
pki:
	go run ./cmd/pki -config $(CONFIG) $(if $(FORCE),-force,)

# ── Benchmark harness (any registered suite) ──────────────────────────────────
# The in-process cluster against one registered suite (cmd/bench -suite). Set
# LLM_CACHE_DIR to cache generations. DATA has no usable default: give a file.
#   make bench SUITE=gsm8k DATA=datasets/benchmark_datasets/deterministic/gsm8k_platinum.jsonl N=50 TYPE=selection BYZ=2:wrong_answer
DATA   ?= dev-v1.1.json
N      ?= 20
TYPE   ?= verification
BYZ    ?=
SUITE  ?= squad
CONFIG ?= cluster_config/config.yaml
bench:
	go run ./cmd/bench -suite $(SUITE) -data $(DATA) -n $(N) -type $(TYPE) -config $(CONFIG) -byzantine "$(BYZ)"

# ── Test set (format: internal/testset) ─────────────────────────────────────
# Splits total_tasks by percentage across clients (and so nodes), application
# categories, and the datasets within each category; writes JSONL.
#   make testset TEST_CONFIG=test_config.yaml
TEST_CONFIG ?=
testset:
	@test -n "$(TEST_CONFIG)" || (echo "ERROR: set TEST_CONFIG=<test config yaml>" && exit 1)
	go run ./cmd/testgen -test-config $(TEST_CONFIG)

# Run a generated test set through the in-process cluster (cmd/bench -testset).
#   make bench-testset TESTSET=testset.jsonl CONFIG=cluster_config/config.yaml OUT=run.jsonl
TESTSET ?= testset.jsonl
OUT     ?=
bench-testset:
	go run ./cmd/bench -testset $(TESTSET) -config $(CONFIG) -byzantine "$(BYZ)" $(if $(OUT),-out $(OUT),)

# ── Run individual nodes (export the config's API keys first: set -a; source .env; set +a) ──
# Each depends on `pki`, so missing keys are generated before the node starts.
run-node-0: pki
	go run ./cmd/node --id 0 --config cluster_config/config.yaml

run-node-1: pki
	go run ./cmd/node --id 1 --config cluster_config/config.yaml

run-node-2: pki
	go run ./cmd/node --id 2 --config cluster_config/config.yaml

run-node-3: pki
	go run ./cmd/node --id 3 --config cluster_config/config.yaml

# ── Run a client (client-$(ID), paired with node $(ID)) ───────────────────────
# Example: make run-client ID=2 ARGS='-type verification -prompt "2+2?"'
ID   ?= 0
ARGS ?=
run-client: pki
	go run ./cmd/client -config $(CONFIG) -id $(ID) $(ARGS)

# ── Tests ─────────────────────────────────────────────────────────────────────
# Every Go test (go test ./...).
test:
	go test ./... -timeout 300s -count=1

# internal/pb is generated but checked in — `make proto` regenerates it, and
# deleting it here would leave the tree unbuildable without protoc installed.
clean:
	rm -rf bin/ .launchers/
