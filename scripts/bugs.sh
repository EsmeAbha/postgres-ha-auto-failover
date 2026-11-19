#!/usr/bin/env bash
# Each deliberate bug against the scenario that should catch it.
# Appends to results/bugs.jsonl.
set -euo pipefail
RUNS=${1:-10}
BIN=${BIN:-./bin/pgfo}
RUN=${RUN:-$HOME/pgfo-run}
mkdir -p results
trap './scripts/cleanup.sh' EXIT
export PGFO_ALLOW_BUGS=1
run() { "$BIN" chaos --bugs "$1" --scenario "$2" --mode "$3" --runs "$RUNS" --run-dir "$RUN/bugs" --out results/bugs.jsonl; }
run promote-ignores-lsn  lag-failover        sync
run skip-fencing         freeze-primary      async
run skip-fencing         partition-primary   async
run no-replica-fence     freeze-agent        sync
run lease-from-recv-time etcd-slow-partition async
