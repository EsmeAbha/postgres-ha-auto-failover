#!/usr/bin/env bash
# The full matrix: every scenario, synchronous and asynchronous, N runs each.
# Appends to results/runs.jsonl, then regenerates results/RESULTS.md.
set -euo pipefail
RUNS=${1:-20}
BIN=${BIN:-./bin/pgfo}
RUN=${RUN:-$HOME/pgfo-run}
mkdir -p results
trap './scripts/cleanup.sh' EXIT
for s in kill-primary freeze-primary freeze-node freeze-agent partition-primary etcd-slow-partition etcd-member-kill etcd-quorum-loss lag-failover switchover; do
  for m in sync async; do
    "$BIN" chaos --scenario "$s" --mode "$m" --runs "$RUNS" --run-dir "$RUN/chaos" --out results/runs.jsonl
  done
done
"$BIN" report --out results/RESULTS.md results/runs.jsonl results/bugs.jsonl 2>/dev/null || "$BIN" report --out results/RESULTS.md results/runs.jsonl
