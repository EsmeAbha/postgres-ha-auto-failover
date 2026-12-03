# postgres-ha-auto-failover

**A high-availability manager for PostgreSQL, in Go. It runs one primary and two streaming replicas, holds the leader lock in a real 3-member etcd cluster, fences an old primary before a new one is promoted, and fails over to the most caught-up replica. A chaos harness injects real faults into real processes and measures RTO, lost writes and split-brain.**

It is a small Patroni or Stolon, built to answer one question with measurements instead of claims: **when the primary dies, freezes or is cut off, do acknowledged writes survive, and can two primaries ever accept writes at once?** The honest answer depends on the replication mode, and the [results](#results) show both:

- **Synchronous mode** (`synchronous_standby_names = 'ANY 1 (others)'`): **0 acknowledged writes lost and 0 split-brain writes in 160 runs** across 8 fault types (kill -9, SIGSTOP of the primary, of its agent, or of both, network partition, slow-then-cut etcd link, etcd member loss, etcd quorum loss).
- **After the double-promotion fix** (December 2026, GitHub-hosted Ubuntu runners): **400 runs, 400 promotions, 0 double promotions**, and 0 acknowledged writes lost and 0 split-brain writes in all 200 sync runs. See [Double promotions: found and fixed](#double-promotions-found-and-fixed).
- **Asynchronous mode**: the same faults **do** lose acknowledged writes. A frozen agent also lets the old primary keep accepting writes after the new one is up. The harness counts both.

Everything here runs against real software: PostgreSQL 16.15, etcd 3.6.16, `pg_rewind`, `pg_basebackup`, `kill -9`, `SIGSTOP`, and a fault-injecting TCP proxy for network partitions. There are no mocks outside the unit tests.

```
 clients ──► router :16005 ── forwards to whoever holds the leader key; cuts every
             (pgfo router)      connection when the leader changes or etcd goes quiet
                 │
     ┌───────────┼───────────────┬──────────────────────┐
     ▼ (link)    ▼ (link)        ▼ (link)               every arrow between nodes runs through a
  node1        node2           node3                    netfault.Link: the harness can blackhole it
  Postgres     Postgres        Postgres                 (both ways or one way), delay it, or cap
  primary ───► standby         standby                  its bandwidth
     │  WAL      ▲  (sync: ANY 1)  ▲
     └───────────┴─────────────────┘
  agent        agent           agent    ◄── each: probe local PG every 500 ms, keep an etcd lease
     │            │               │          (TTL 5 s), publish state, run the rules in package ha,
     └─────(link)─┴───(link)──────┴──► etcd x3 (e1 e2 e3: real Raft, real leases)
                                         /pgfo/<cluster>/leader      (attached to the leader's lease)
                                         /pgfo/<cluster>/members/*   (each attached to its agent's lease)
                                         /pgfo/<cluster>/history | pause | switchover | handover
```

## Contents

- [Quickstart](#quickstart)
- [How a failover works](#how-a-failover-works)
- [The fencing argument](#the-fencing-argument)
- [Async vs sync: what the measurements say](#async-vs-sync-what-the-measurements-say)
- [Results](#results), produced by the harness
- [Double promotions: found and fixed](#double-promotions-found-and-fixed)
- [Deliberate bugs](#deliberate-bugs)
- [Client routing: why a proxy](#client-routing-why-a-proxy)
- [Operations](#operations): status API, metrics, CLI, runbook, SLOs
- [Postmortems](#postmortems)
- [Limits](#limits)

## Quickstart

Linux or WSL. **No root needed:** `make deps` downloads Go 1.27.4, unpacks the PostgreSQL 16 packages with `apt-get download` + `dpkg -x` into `~/pgbin`, and downloads etcd 3.6.16 into `~/etcd-bin`.

```sh
make deps          # once: Go, PostgreSQL 16 and etcd under $HOME
make test          # unit tests: decision logic on a fake clock, the fault proxy, the checkers
make demo          # real cluster: kill -9 the primary twice, switch over twice, print the results table
```

`make demo` runs two harness scenarios, 2 iterations each (an estimated 2 minutes). **The `demo` command itself has not been run end to end yet**: the WSL environment failed first. The harness code it calls ran 365 iterations, and `pgfo up`, `status`, `switchover`, `pause` and `resume` were each run against a live cluster. It starts 3 etcd members, 3 Postgres nodes with their agents, and the router. It writes through the router while it kills the primary, then waits for the old primary to come back as a standby (via `pg_rewind`). It checks every acknowledged write against the final primary and prints the same table as the full chaos run. Every process is cleaned up when it finishes.

To poke at a running cluster yourself:

```sh
make up                                    # 3-node cluster until Ctrl-C
psql "host=127.0.0.1 port=16005 user=postgres"   # through the router
./bin/pgfo status                          # leader, roles, LSNs, lag, lease
./bin/pgfo switchover --to node3           # planned, no data loss
./bin/pgfo pause / ./bin/pgfo resume       # maintenance mode
curl -s 127.0.0.1:16041/status | jq .      # one agent's view and its recent decisions
curl -s 127.0.0.1:16041/metrics            # Prometheus
```

Full chaos matrix (each scenario, both modes, 20 runs each; about 2.5 hours): `make chaos`. The deliberate bugs: `make bugs`.

## How a failover works

Each agent runs a 500 ms loop: probe the local Postgres, renew its etcd lease, publish its state (`role`, `lsn`, `replay_lsn`, `receiving`, `following`), read the whole cluster prefix in one call, then act:

1. **The leader** renews its lease. If its Postgres misses 2 probes in a row, it **fences** (SIGKILLs every Postgres process of the instance, found through `/proc`) and then releases the leader key.
2. **When there is no leader key**, every standby first **stops streaming from the old primary**: it rewrites `primary_conninfo = ''` and reloads, and the WAL receiver exits. Only then does it take part in the election.
3. **The election** (`ha.Elect`, a pure function) promotes only when **every** live standby has stopped streaming, **at least N-1 = 2** nodes report, and no live agent still reports a running primary. The candidate is the reporter with the **highest LSN**; ties go to the lowest name. The winner takes the leader key with an etcd transaction (`create_revision == 0`). It sets `synchronous_standby_names` **before** `pg_ctl promote`, so even its first commit waits for a standby. It promotes with `pg_ctl promote -W` (no wait) and keeps renewing its lease every tick until the probe shows the server out of recovery; only then is the promotion recorded. A promotion not finished after 30 s is fenced.
4. **The other standby** points `primary_conninfo` at the new leader and reloads; Postgres follows the timeline switch. A standby that has not streamed for 10 s is assumed to have diverged and is rewound.
5. **The old primary**, once reachable again, releases its key, revokes its old lease, runs `pg_rewind` against the new primary, and starts as its standby. If `pg_rewind` fails twice, it re-clones with `pg_basebackup`.

**Why N-1 reports.** With `ANY 1` on 3 nodes, an acknowledged commit exists on the primary plus at least one standby: 2 of the 3 nodes. Any 2 nodes therefore include one that has it, and the highest LSN among them covers every acknowledged write. With only one report, the one node holding the last acknowledged commit may be the silent one, so the agents wait. That is a deliberate availability cost; see [Limits](#limits).

**Planned switchover** (`pgfo switchover`): the primary stops with `pg_ctl stop -m fast`. Its walsenders send WAL up to the shutdown checkpoint and wait for the standbys to flush it. The primary reads that checkpoint's LSN from `pg_controldata`, then in one etcd transaction writes a `handover` record (on its own 15 s lease), deletes the request and releases the leader key. Only the named target may then take over, and only once its **replay** LSN is past the checkpoint. The old primary restarts as a standby with no rewind: its WAL is a prefix of the new timeline.

## The fencing argument

The danger in any lease-based failover: the old primary does not know it has lost the lease (it is frozen, partitioned, or its clock lies) and keeps accepting writes after a new primary is promoted. pg-failover has **two independent fences**. The second still holds when the first cannot run.

**Fence 1: the leader fences itself before etcd can expire its lease.** An agent that sends a keepalive at local time `s` knows etcd received it at some time `r >= s`. etcd then sets the lease to expire at `r + TTL`, so it cannot expire before `s + TTL`. The agent's **fencer goroutine**, separate from the main loop so a hung etcd call cannot delay it, kills the local Postgres at `s + TTL - margin` (TTL 5 s, margin 1 s), unless a later keepalive has succeeded. A new leader can only take the key after etcd has expired the old lease, so it is promoted after the old Postgres is dead. The kill is SIGKILL on every process of the instance: it works on a frozen process and does no network I/O. This assumes:

- **bounded clock-rate drift** between the agent and etcd (not synchronized clocks). The margin absorbs drift and the time the kill takes;
- **the agent runs.** A paused or frozen agent cannot fence. That is what fence 2 is for.

Measuring the lease from when the keepalive's **response arrived** instead of when it was sent is the classic mistake. It is deliberate bug `lease-from-recv-time`, and the `etcd-slow-partition` scenario is built to catch it.

**Fence 2: an old primary cannot get a synchronous ack.** Before anyone compares LSNs, every standby disconnects from the old primary (step 2 above), and the election refuses to run until all of them have. In synchronous mode, a commit needs a standby's flush, so once both standbys have disconnected the old primary cannot acknowledge anything, even if it is running, its agent is frozen, and a client is connected to it. Its commits hang and the client never gets an ack. This fence needs no clock and no cooperation from the old node, which is why `freeze-agent` and `freeze-node` show 0 split-brain writes in sync mode.

**Async mode has only fence 1.** When the agent itself is frozen while its Postgres keeps running (`freeze-agent`), nothing stops the old primary. It keeps acknowledging writes from clients that can still reach it, the new primary does the same, and those writes are discarded by `pg_rewind` when the old node rejoins. The harness measures it below. Patroni closes this gap with a hardware or kernel watchdog that reboots the node when the agent stops petting it; that is not implemented here (see [Limits](#limits)).

**The router is a third, weaker layer:** it closes every client connection the moment the leader key changes or disappears, and stops routing if etcd has been unreachable for one TTL. It keeps routed clients off an old primary, but cannot stop a client that connects to the old primary directly. The harness keeps exactly such a client next to every node.

## Async vs sync: what the measurements say

From the results table below (20 runs per row unless stated):

| | Synchronous (`ANY 1`) | Asynchronous |
|---|---|---|
| Acknowledged writes lost, all faults | **0** in 160 runs | **4,817** in 155 runs: 1,900 in `freeze-agent`, 2,874 in `partition-primary`, 42 in `kill-primary` (13 of 20 runs), 1 in `etcd-slow-partition` |
| Split-brain writes (two primaries accepting writes) | **0** | **1,308**, all in `freeze-agent` (20 of 20 runs) |
| `kill -9` the primary, RTO p50 | 3.0 s | 2.6 s |

Where async loses writes, and why:
- **`kill-primary`**: whatever WAL the standbys had not yet received when the primary died. On loopback that is a handful of commits (42 over 20 runs). Under replication lag it grows. In two earlier `lag-failover` runs (standbys capped at 40 and 400 KB/s; an earlier build, since the matrix was cut short before this scenario, see [Limits](#limits)), async lost **5,197 and 5,264** of about 11,300 acknowledged writes per run. In two sync runs it lost 0, at about a third of the write rate.
- **`partition-primary`**: a client on the cut-off primary's side keeps getting acks for the 4 s until the primary fences itself. Those commits never left the node, and `pg_rewind` discards them. In sync mode the same commits hang instead of being acknowledged.
- **`freeze-agent`**: the frozen agent cannot fence, so the old primary keeps acknowledging writes after the new one is up (fence 1 is gone and async has no fence 2).

The price of sync mode: every commit waits for a standby's flush. On this loopback setup, the router writers acknowledged between about the same number (`kill-primary`) and 39 % fewer (`freeze-primary`) writes per run in sync mode; compare the "Acked writes" columns. With one standby down the cluster keeps writing, but with both down it stops, by design.

## Results

All numbers below are written by `pgfo report` from the harness's own records (`results/runs.jsonl`, `results/bugs.jsonl`); none are typed by hand. [`results/RESULTS.md`](results/RESULTS.md) is the generated file.

**What each run does.** Start from a converged cluster: a primary and two standbys streaming from it. Run 4 writers through the router, plus a "probe" writer beside each node that writes **directly** to that node's Postgres (on its side of any partition). Every write is an `INSERT` with a unique id, and a write counts as acknowledged only if COMMIT returned success. After 3 s (8 s in `lag-failover`), inject the fault. Wait until the cluster has converged again: a new leader and both other nodes streaming from it, including the old primary after `pg_rewind`. Write for 2 more s, then stop. Wait until every standby has replayed everything, then check:

- **Acked writes lost:** acknowledged ids missing from the final primary (router and probe writers).
- **Split-brain writes:** a write acknowledged by node A that was **sent after** node B had already acknowledged one, where A was primary before B. All clients share one process and one monotonic clock, so "sent after" is a strict real-time order. This is two primaries accepting writes at once.
- **Diverged replicas:** a standby whose row count differs from the primary's after full replay.
- **RTO:** the longest gap between acknowledged router writes after the fault, as a client sees it. With 20 runs, p99 is the maximum.

Hardware: one laptop (Intel i7-10750H, 6 cores; WSL2 Ubuntu 24.04 with 11 GB; Windows 11), everything on loopback, `GOFLAGS=-p=1`. Lease TTL 5 s, margin 1 s, loop 500 ms, failure threshold 2 probes.

| Scenario | Mode | Runs | Converged | RTO p50 | RTO p99 | RTO max | Acked writes (router + probe) | Acked writes lost | Runs losing acked writes | Split-brain writes | Diverged replicas | Promotions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| kill-primary | sync | 20 | 20 | 3.0 s | 4.6 s | 4.6 s | 47351 + 5211 | 0 | 0 | 0 | 0 | 20 |
| kill-primary | async | 20 | 20 | 2.6 s | 16.0 s | 16.0 s | 47645 + 5303 | 42 | 13 | 0 | 0 | 21 |
| freeze-primary | sync | 20 | 20 | 4.7 s | 13.1 s | 13.1 s | 44620 + 5597 | 0 | 0 | 0 | 0 | 21 |
| freeze-primary | async | 20 | 20 | 4.2 s | 13.2 s | 13.2 s | 73400 + 7544 | 0 | 0 | 0 | 0 | 22 |
| freeze-node | sync | 20 | 20 | 7.5 s | 16.6 s | 16.6 s | 54160 + 6025 | 0 | 0 | 0 | 0 | 21 |
| freeze-node | async | 20 | 20 | 6.6 s | 17.0 s | 17.0 s | 55070 + 6331 | 0 | 0 | 0 | 0 | 23 |
| freeze-agent | sync | 20 | 20 | 2.1 s | 16.9 s | 16.9 s | 71239 + 8934 | 0 | 0 | 0 | 0 | 23 |
| freeze-agent | async | 20 | 20 | 1.9 s | 15.9 s | 15.9 s | 91723 + 11926 | 1900 | 20 | 1308 | 0 | 22 |
| partition-primary | sync | 20 | 20 | 7.0 s | 15.9 s | 15.9 s | 77247 + 9576 | 0 | 0 | 0 | 0 | 21 |
| partition-primary | async | 20 | 20 | 7.0 s | 11.9 s | 11.9 s | 119076 + 15073 | 2874 | 20 | 0 | 0 | 21 |
| etcd-slow-partition | sync | 20 | 20 | 3.9 s | 16.1 s | 16.1 s | 103204 + 12463 | 0 | 0 | 0 | 0 | 23 |
| etcd-slow-partition | async | 20 | 20 | 3.3 s | 6.0 s | 6.0 s | 119247 + 12667 | 1 | 1 | 0 | 0 | 20 |
| etcd-member-kill | sync | 20 | 20 | 0.1 s | 0.4 s | 0.4 s | 61216 + 8145 | 0 | 0 | 0 | 0 | 0 |
| etcd-member-kill | async | 20 | 20 | 0.1 s | 0.4 s | 0.4 s | 74143 + 8547 | 0 | 0 | 0 | 0 | 0 |
| etcd-quorum-loss | sync | 20 | 20 | 11.9 s | 15.2 s | 15.2 s | 47961 + 6074 | 0 | 0 | 0 | 0 | 20 |
| etcd-quorum-loss | async | 15 | 14 | 10.4 s | 14.6 s | 14.6 s | 50076 + 5557 | 0 | 0 | 0 | 0 | 14 |

`lag-failover` and `switchover` have **no rows**: the 20-run matrix stopped before reaching them, when the WSL environment failed (below). Earlier 2-run runs: `switchover` lost 0 in sync and async (RTO 1.7 to 2.6 s), and `lag-failover` sync lost 0. The sync runs used the final agent code; the async ones used an earlier build without the fork-point check from the postmortem below. Those are harness log lines, not table rows.

### Reading the table

- **Sync mode: 0 acknowledged writes lost, 0 split-brain writes, 0 diverged replicas in all 160 runs** across 8 fault types. `pgfo report --check` enforces this and passes on `results/runs.jsonl`.
- **etcd faults:** losing 1 of 3 members never caused a failover (Promotions 0); the longest write gap was 0.4 s. Losing quorum fenced the primary: writes stopped for about the outage (12 s), then the cluster re-elected (1 promotion per run, nothing lost). One async quorum-loss run (#15) did not converge, and the matrix stopped there. The next command failed with `read-only file system` on the WSL disk, and the WSL distro then crashed. The likeliest cause is the host environment, not pg-failover, but that is not proven.
- **RTO has two modes.** p50 is 2 to 5 s for crash-type faults and about TTL + 2 s (7 s) when nobody can release the leader key (partition, frozen node). The p99 column (the worst of 20) is 12 to 17 s in most rows. That comes from one pattern: **18 iterations had two promotions instead of one** (the Promotions column exceeds Runs), and every one of them was iteration 16 or later of its cluster, i.e. after the 15th failover on the same cluster. This table predates the fix in [Double promotions: found and fixed](#double-promotions-found-and-fixed). None of the 18 lost an acknowledged write in sync mode, and none had split-brain writes in sync mode. They were two promotions one after the other, not two primaries at once. Over iterations 1 to 15 only (computed from the same records), the worst RTO was 4.3 s for `kill-primary`, 5.7 s for `freeze-primary`, 7.5 s for `partition-primary` and 10.4 s for `freeze-node`.
- **No false acks:** 0 commits came back with "canceling wait for synchronous replication" in 365 runs (`sync_cancelled`). The harness uses a deadline-only timeout on its connections, so it never sends a cancel that would turn an unreplicated commit into a "success".

## Double promotions: found and fixed

**Symptom** (the WSL matrix above): 18 of the 320 fault iterations promoted twice. Each of those added about 10 s of outage, and all of them came after the 15th failover on the same cluster. In sync mode none lost a write or had split-brain writes. The second promotion came after the first new primary was gone, not alongside it.

**Root cause.** The agent promoted with `pg_ctl promote -w -t 30` **on its main loop**, and the main loop is the only place keepalives are sent. While `pg_ctl` waited for the promotion to finish, the lease was not renewed. The fencer goroutine kills Postgres at TTL - margin (4 s) after the last keepalive was sent. So any promotion slower than about 4 s, minus whatever the step had already spent, killed the brand-new primary. The node then waited out `rejoin_wait` (10 s), came back as a standby with the highest LSN and was elected again. That gives two promotions and about 10 s more outage, the shape of every one of the 18. The fence was doing its job: the bug was that the agent stopped renewing a lease it still had a right to.

**Fix** (`internal/agent/agent.go`, `internal/pg/pg.go`): promote with `pg_ctl promote -W`, return to the loop (which keeps renewing the lease), and record the promotion once the probe sees the server out of recovery. A promotion still unfinished after 30 s is fenced, as before.

**Regression test and scenario.** The new `slow-promote` scenario gives every agent a `pg_ctl` wrapper that makes each promotion take 5 s, more than TTL - margin. Then it kills -9 the primary. `TestSlowPromotionIsNotFenced` (`internal/chaos`) runs it on a real cluster and requires exactly one promotion per kill, a converged cluster and no lost writes. CI runs it in the `chaos-short` job; it skips when no PostgreSQL/etcd binaries are configured.
- **Before the fix**, the CI test failed: the first iteration never converged within 120 s. The chaos run (`--runs 10`) shows why. In sync and async alike, each new leader was fenced exactly 4.07 s after taking the key, while its 5 s promotion was still running, and node1 and node2 then took turns doing the same thing for two minutes. The double promotions in the WSL matrix are the milder version, a promotion that finishes just before the fence.
- **After the fix**, the test passes, and `slow-promote` converged in 25 of 25 runs per mode with exactly 25 promotions. The agent logged "PROMOTED ... in 5.5 s". RTO p50 was 8.1 s sync and 7.5 s async, the 5 s promotion included. Sync lost 0 writes.

**Re-run after the fix** (GitHub-hosted `ubuntu-24.04` runners, 2 vCPU, PostgreSQL 16 from apt, etcd 3.6.16; one runner per scenario and mode, 25 iterations each on one cluster; workflow `chaos.yml`). Generated by `pgfo report` from [`results/github-2026-12-03/after-fix.jsonl`](results/github-2026-12-03/after-fix.jsonl):

| Scenario | Mode | Runs | Converged | RTO p50 | RTO p99 | RTO max | Acked writes (router + probe) | Acked writes lost | Runs losing acked writes | Split-brain writes | Diverged replicas | Promotions |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| kill-primary | sync | 25 | 25 | 2.9 s | 3.2 s | 3.2 s | 92093 + 7095 | 0 | 0 | 0 | 0 | 25 |
| kill-primary | async | 25 | 25 | 2.4 s | 2.7 s | 2.7 s | 104217 + 8148 | 6 | 3 | 0 | 0 | 25 |
| freeze-primary | sync | 25 | 25 | 4.7 s | 5.5 s | 5.5 s | 115661 + 9432 | 0 | 0 | 0 | 0 | 25 |
| freeze-primary | async | 25 | 25 | 4.1 s | 4.4 s | 4.4 s | 140840 + 11463 | 0 | 0 | 0 | 0 | 25 |
| freeze-node | sync | 25 | 25 | 6.8 s | 7.1 s | 7.1 s | 121690 + 9627 | 0 | 0 | 0 | 0 | 25 |
| freeze-node | async | 25 | 25 | 6.6 s | 7.0 s | 7.0 s | 109497 + 9095 | 0 | 0 | 0 | 0 | 25 |
| freeze-agent | sync | 25 | 25 | 1.7 s | 2.4 s | 2.4 s | 208997 + 16262 | 0 | 0 | 0 | 0 | 25 |
| freeze-agent | async | 25 | 25 | 1.5 s | 1.9 s | 1.9 s | 246870 + 22464 | 3849 | 25 | 3021 | 0 | 25 |
| partition-primary | sync | 25 | 25 | 7.4 s | 7.8 s | 7.8 s | 254522 + 18224 | 0 | 0 | 0 | 0 | 25 |
| partition-primary | async | 25 | 25 | 6.6 s | 6.9 s | 6.9 s | 270817 + 24377 | 4580 | 25 | 0 | 0 | 25 |
| etcd-slow-partition | sync | 25 | 25 | 3.3 s | 3.8 s | 3.8 s | 321219 + 23024 | 0 | 0 | 0 | 0 | 25 |
| etcd-slow-partition | async | 25 | 25 | 2.9 s | 3.4 s | 3.4 s | 333067 + 24288 | 1 | 1 | 0 | 0 | 25 |
| switchover | sync | 25 | 25 | 1.6 s | 2.1 s | 2.1 s | 130680 + 9365 | 0 | 0 | 0 | 0 | 25 |
| switchover | async | 25 | 25 | 1.8 s | 2.0 s | 2.0 s | 118761 + 9403 | 0 | 0 | 0 | 0 | 25 |
| slow-promote | sync | 25 | 25 | 8.1 s | 8.6 s | 8.6 s | 89128 + 6711 | 0 | 0 | 0 | 0 | 25 |
| slow-promote | async | 25 | 25 | 7.5 s | 7.9 s | 7.9 s | 104496 + 8125 | 3 | 1 | 0 | 0 | 25 |

That is **400 runs, 400 promotions, 0 double promotions**. In sync mode: 0 acknowledged writes lost, 0 split-brain writes, 0 diverged replicas in 200 runs (`pgfo report --check` passes). Async mode still loses writes and, in `freeze-agent`, takes split-brain writes, for the reasons given above.

**What this does and does not prove.** On these runners the unfixed build did **not** double-promote either. In the same 7 fault scenarios plus `switchover`, 350 runs at 25 iterations per cluster ([`before-fix.jsonl`](results/github-2026-12-03/before-fix.jsonl), [`BEFORE-FIX.md`](results/github-2026-12-03/BEFORE-FIX.md)) gave 0 double promotions. Promotions there took 0.1 to 0.44 s, far below the 4 s at which the bug bites. So the ordinary scenarios cannot show the count dropping, and the evidence for the fix is `slow-promote`: before the fix it never converged, after it 50 of 50 runs did, with one promotion each. The WSL agent logs were lost with that disk, so I can't show that the WSL double promotions had slow promotions. What I can say is that this code path produces exactly their shape. The likely trigger there is the WSL disk degrading late in the matrix, shortly before it went read-only (see below). `etcd-member-kill`, `etcd-quorum-loss` and `lag-failover` were not re-run.

## Deliberate bugs

The code carries switchable bugs. They are only accepted with `--bugs` **and** `PGFO_ALLOW_BUGS=1`; an agent started with one logs `DELIBERATE BUGS ENABLED` and shows it in `/status`. Each is aimed at one safety rule, and each has a scenario that catches it. Unit tests cover all four on a fake clock as well.

| Bug | What it breaks | Caught by |
|---|---|---|
| `promote-ignores-lsn` | picks the failover candidate by name, not by LSN | `lag-failover`, sync: the lower-named standby is throttled to 40 KB/s, so the bug promotes the one missing acknowledged writes |
| `skip-fencing` | the old leader stops acting as leader but leaves Postgres running | `freeze-primary` and `partition-primary`, async: the old primary resumes or keeps running and accepts writes after the new one is up |
| `no-replica-fence` | standbys keep streaming from the old primary during the election | `freeze-agent`, sync: the old primary keeps getting synchronous acks from the standby that was not promoted |
| `lease-from-recv-time` | lease timed from when the keepalive reply arrived | `etcd-slow-partition`, async: replies delayed 3.5 s, then requests dropped; the bug believes it holds the lease 3.5 s longer than etcd does |

Measured (10 runs per bug, generated by `pgfo report` from `results/bugs.jsonl`):

| Bug | Scenario | Mode | Runs | Caught | Acked writes lost | Split-brain writes | Diverged replicas | Example |
|---|---|---|---|---|---|---|---|---|
| lease-from-recv-time | etcd-slow-partition | async | 10 | 10/10 | 714 | 396 | 0 | run 1: lost 66, split-brain 30, diverged 0, converged=true |
| no-replica-fence | freeze-agent | sync | 10 | 10/10 | 407 | 0 | 0 | run 1: lost 37, split-brain 0, diverged 0, converged=true |
| promote-ignores-lsn | lag-failover | sync | 10 | 9/10 | 13708 | 0 | 0 | run 1: lost 1599, split-brain 0, diverged 0, converged=true |
| skip-fencing | freeze-primary | async | 10 | 9/10 | 12 | 12 | 0 | run 1: lost 2, split-brain 2, diverged 0, converged=true |
| skip-fencing | partition-primary | async | 10 | 10/10 | 5422 | 3181 | 0 | run 1: lost 492, split-brain 294, diverged 0, converged=true |

"Caught" means the run lost an acknowledged write, had a split-brain write, left a diverged replica, or failed to converge. Two runs out of 50 were not caught:
- In one `skip-fencing` / `freeze-primary` run, no probe write happened to land in the roughly 0.5 s between SIGCONT and the agent noticing a stray primary.
- In one `promote-ignores-lsn` run, the killed primary itself ended up primary again and nothing was lost. The cluster directory was reused before I looked at its logs, so I can't say exactly how.

Correct builds of the same scenarios are in the main table: 0 everywhere in sync mode.

## Client routing: why a proxy

Two options were on the table: libpq multi-host (`host=a,b,c target_session_attrs=read-write`) and a proxy. **This repo uses a small TCP proxy (`pgfo router`)**, for three reasons:

1. **It follows the lock, not the server's opinion of itself.** libpq's `read-write` check asks each server whether it is in recovery. A frozen-then-resumed old primary, or one that cannot see etcd, still says "read-write" until it is fenced, so libpq can send a client to it. The router routes only to the node holding the leader key that reports itself primary.
2. **It cuts old connections.** When the leader changes, the router closes every connection to the old one. With libpq, a client already connected to the old primary stays there until something breaks the TCP connection.
3. **It is networking**: a fault on that path is something the harness can inject and measure.

The cost: the router is one more hop and, as written, a single process. A production setup would run several behind a VIP or DNS, or use HAProxy with the agents' `GET /primary` health check, which returns 200 only on a leader with a running primary (Patroni's REST API works the same way).

## Operations

- **Agent HTTP API** (`--api`, `127.0.0.1:1604x` in the test cluster). `GET /status` returns the probe, lease, leader, every member, the last election decision and the last 50 events, each with its reason. `GET /metrics` serves Prometheus. `GET /primary` is a load-balancer health check.
- **Metrics:** `pgfo_replication_lag_bytes{standby,sync_state}`, `pgfo_failovers_total`, `pgfo_seconds_since_last_failover`, `pgfo_lease_valid`, `pgfo_lease_remaining_seconds`, `pgfo_is_leader`, `pgfo_is_primary`, `pgfo_fences_total`, `pgfo_rewinds_total`, `pgfo_basebackups_total`, `pgfo_etcd_reachable`, `pgfo_paused`, and router metrics (`pgfo_router_target`, route changes, active connections). [`deploy/prometheus.yml`](deploy/prometheus.yml) and [`deploy/alerts.yml`](deploy/alerts.yml) both pass `promtool check config` (Prometheus 3.15.1), and the live `/metrics` output of an agent and of the router passes `promtool check metrics`.
- **CLI:** `pgfo status`, `pgfo switchover [--to node]`, `pgfo pause`, `pgfo resume`.
- **[Runbook](docs/runbook.md):** one section per alert, the election's refusal reasons and what each means, etcd quorum loss, maintenance.
- **[SLOs](docs/slo.md):** RTO and RPO targets next to the measured values.

## Postmortems

Real bugs hit while building this, written up blamelessly:

- [A diverged standby looked healthy and was never rewound](docs/postmortems/2026-11-19-diverged-standby-never-rewound.md). "A WAL receiver process exists" was taken to mean "WAL is arriving". Found because a deliberate bug drove the cluster into a state correct runs never reach. Fixed with a fork-point check against the leader's timeline history before following it.
- [The first rejoin after a failover failed in pg_rewind](docs/postmortems/2026-11-19-pg-rewind-jit.md). The relocated Postgres binaries had no libLLVM, and `pg_rewind`'s file-list query was the first one expensive enough to JIT.
- [The chaos harness checked a dead node for lost writes](docs/postmortems/2026-11-19-harness-stale-convergence.md). It declared the cluster converged from member records published before the fault.

## Limits

What this is not, and what was not tested:

- **No watchdog, so async mode is not split-brain safe.** If the agent freezes while its Postgres runs (`freeze-agent`, async), the old primary keeps acknowledging writes after the new one is promoted. The harness measures it rather than hiding it. Patroni closes this with `/dev/watchdog`, which reboots the node if the agent stops petting it. That needs root, which this machine does not have, so it is not implemented. Sync mode is protected by fence 2 instead.
- **The fence is local.** The agent SIGKILLs its own Postgres. There is no STONITH: a node whose agent is dead and whose Postgres is alive cannot be fenced from outside. In sync mode such a primary cannot acknowledge writes; in async mode it can, as above.
- **Static synchronous quorum.** `ANY 1 (the other two)`, and failover needs N-1 = 2 fenced standbys reporting. If one standby is down and the primary then fails, there is no automatic failover. Patroni's dynamic synchronous set would allow it; not implemented.
- **One machine.** All 3 nodes, 3 etcd members, the router and the harness share one laptop and one clock. Partitions are a user-space TCP proxy that holds bytes (`internal/netfault`), not kernel packet loss, because there is no root. Clock-rate drift between hosts, which the fencing margin exists to absorb, is never exercised. Latency on loopback is far below a real network, so the RTOs here are lower bounds for a multi-host deployment with the same TTL.
- **20 runs per scenario.** p99 is the maximum of 20. Rare interleavings can need thousands of runs to show up. A deterministic simulator is the right tool for that; this repo gives that up in exchange for testing real processes.
- **Not production-hardened:** trust authentication on 127.0.0.1, no TLS anywhere (Postgres, etcd, router), no replication slots (`wal_keep_size = 256MB` instead, so a standby further behind than that needs `pg_basebackup`, a fallback that exists but no scenario forces). The router is a single process.
- **Not tested:** disk full or slow disks, corrupted WAL, more than 3 nodes, cascading replication, logical replication slots across failover, major-version upgrades, a node being down across several failovers in a row.
- **One agent loop does the etcd calls in sequence** (keepalive, read, publish, all with 1 s timeouts; the keepalive's timeout is TTL - margin). If etcd answers slowly, a leader fences itself even though etcd might still consider it the leader. That is the safe direction, at the cost of availability.
- **Double promotions: fixed, but only shown under an injected slow promotion.** The 18 double promotions in the WSL matrix match a real bug: a blocking `pg_ctl promote -w` stopped lease renewal, so a promotion slower than about 4 s was fenced. It is fixed (see [above](#double-promotions-found-and-fixed)). On GitHub runners neither build double-promoted in the ordinary scenarios, so the before/after evidence is the `slow-promote` scenario. The WSL logs were lost, so their trigger (most likely a slow, failing disk) is inferred, not observed. The WSL table above was not re-run.
- **Other slow steps on a leader still share the loop with the keepalive.** A `pg_ctl reload` or a stalled probe on the leader can still delay renewal; each is bounded (5 s and 1 s), and a delay fences, which is the safe direction.
- **The 20-run matrix is incomplete.** `lag-failover` and `switchover` were never reached, and `etcd-quorum-loss` async has 15 runs, one of which did not converge. While the matrix was running, the WSL disk went read-only (`unlinkat ... read-only file system`) and the Ubuntu-24.04 distro would not restart (`Wsl/Service/CreateInstance/E_FAIL`). The two missing scenarios have only the 2-run results quoted above, plus the 10-run `promote-ignores-lsn` bug runs, which use `lag-failover`.
- **CI** (`.github/workflows/ci.yml`) runs vet, the unit tests, govulncheck, a short chaos run (kill-primary and switchover, sync, 3 runs each, then `pgfo report --check`) and the `slow-promote` regression test on GitHub's Ubuntu runners. The full matrix is a manual workflow (`chaos.yml`).

## Layout

```
cmd/pgfo/            agent | router | up | demo | status | switchover | pause | resume | chaos | report
internal/ha/         decision logic, no I/O: lease + fencing state machine, election, failure detector, bugs
internal/agent/      the agent loop, fencer goroutine, HTTP API and metrics
internal/pg/         initdb / pg_ctl / pg_basebackup / pg_rewind / pg_controldata, and /proc process discovery
internal/dcs/        etcd: leases, leader key transactions, member status, history, switchover/handover
internal/router/     TCP proxy that follows the leader key
internal/netfault/   fault-injecting TCP link: blackhole (both ways or one), delay, bandwidth cap
internal/cluster/    starts and tears down the whole local cluster
internal/chaos/      workload, scenarios, checkers (lost / split-brain / divergence / RTO), report
docs/                runbook, SLOs, postmortems
deploy/              Prometheus scrape config and alert rules
results/             harness output (JSONL) and the generated RESULTS.md
```

MIT licensed.
