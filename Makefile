# Runs on Linux (or WSL). GOFLAGS=-p=1 keeps memory low on a shared machine.
export GOFLAGS ?= -p=1
GO ?= $(shell command -v go 2>/dev/null || echo $(HOME)/go-sdk/go/bin/go)
RUN ?= $(HOME)/pgfo-run
RUNS ?= 20

.PHONY: deps build test vet vuln demo up chaos chaos-short bugs report clean-procs

deps:            ## Go, PostgreSQL 16 and etcd into $HOME, no root needed
	./scripts/setup-deps.sh

build:
	$(GO) build -o bin/pgfo ./cmd/pgfo

test:            ## unit tests (fake clock, no Postgres needed)
	$(GO) test ./...

vet:
	$(GO) vet ./...

vuln:
	$(GO) run golang.org/x/vuln/cmd/govulncheck@v1.7.0 ./...

demo: build      ## real cluster: kill -9 the primary twice, switch over twice, print the results table
	./bin/pgfo demo --run-dir $(RUN)/demo

up: build        ## a 3-node cluster until Ctrl-C; clients on 127.0.0.1:16005
	./bin/pgfo up --run-dir $(RUN)/up

chaos: build     ## the full matrix: every scenario x sync/async x $(RUNS) runs (about 2.5 hours)
	./scripts/chaos-all.sh $(RUNS)

chaos-short: build  ## what CI runs: kill-primary + switchover, sync, 3 runs each
	./bin/pgfo chaos --scenario kill-primary,switchover --mode sync --runs 3 --run-dir $(RUN)/ci --out results/ci.jsonl
	./bin/pgfo report --check results/ci.jsonl

bugs: build      ## each deliberate bug against the scenario that should catch it
	./scripts/bugs.sh

report: build
	./bin/pgfo report --out results/RESULTS.md results/runs.jsonl results/bugs.jsonl

clean-procs:     ## kill anything a crashed run left behind
	./scripts/cleanup.sh
