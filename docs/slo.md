# SLOs: RTO and RPO, targets against measured values

The targets are what a team running this could promise. The measured values come from the chaos harness (`results/RESULTS.md`; 20 runs per scenario and mode, one laptop, loopback network, lease TTL 5 s). With 20 runs, "p99" is the worst run, so it is quoted as the maximum.

## Definitions

- **RTO** (recovery time objective): the longest time a client writing through the router goes without an acknowledged write after a fault. The harness measures it from its own clients, not from agent logs.
- **RPO** (recovery point objective): acknowledged writes missing from the cluster after it has recovered. A write counts as acknowledged only if COMMIT returned success.

## Targets and measurements

| Objective | Target | Measured (p50 / worst of 20) | Met? |
|---|---|---|---|
| RPO, synchronous mode, any single fault | 0 acknowledged writes lost | **0** lost in 160 runs over 8 fault types | yes |
| No two primaries accepting writes (sync) | 0 split-brain writes | **0** | yes |
| RTO, primary crash (`kill-primary`, sync) | 10 s | 3.0 s / 4.6 s | yes |
| RTO, primary frozen (`freeze-primary`, sync) | 10 s | 4.7 s / 13.1 s | no: the worst run was a double promotion (open issue, see README) |
| RTO, primary partitioned or node frozen (sync) | 15 s | 7.0 s / 15.9 s (partition), 7.5 s / 16.6 s (freeze-node) | no, by about 1 s: same double-promotion tail; iterations 1 to 15 worst 7.4 s and 8.0 s |
| One etcd member lost | no failover, write gap under 1 s | 0 promotions in 40 runs, gap 0.1 s / 0.4 s | yes |
| etcd quorum lost for 12 s | no second primary; writes back within 10 s of quorum returning | 0 split-brain; write gap 11.9 s / 15.2 s. The gap starts at the fence, about 4 s after the fault, so writes resumed about 4 to 7 s after quorum returned | yes |
| Planned switchover | 0 lost, under 5 s | 0 lost, 1.7 to 2.6 s, in **2-run** earlier runs only (the 20-run matrix stopped before this scenario) | not established at 20 runs |
| RPO, asynchronous mode | none promised | 4,817 acknowledged writes lost in 155 runs; 1,308 split-brain writes (`freeze-agent`) | n/a |

## How the RTO budget adds up (unplanned failover)

| Step | Budget | Where it comes from |
|---|---|---|
| Detect | 1 s (crash) to 4 s (lost etcd) | 2 failed probes at 500 ms; or TTL - margin = 4 s before a leader cut off from etcd fences itself |
| Lease expiry at etcd | up to 5 s after the last renewal | only when the old leader cannot release the key itself (partition, frozen agent) |
| Standbys stop streaming, report, elect | about 1 s | 2 loop ticks |
| Promote | about 0.1 to 0.5 s | `pg_ctl promote -W`; the agent keeps renewing its lease until the server leaves recovery (a slower promotion used to be fenced at 4 s, see README) |
| Repoint the other standby, so sync commits can complete | about 0.5 to 1 s | 1 tick + reload |
| Router notices | 100 ms | etcd poll interval |

That is why crash-type faults (`kill-primary`, `freeze-primary`) recover in about 3 to 5 s, while faults where nobody can release the key (`partition-primary`, `freeze-node`) take about TTL + 2 s. Lowering the TTL shortens the second group. The cost is more false failovers when etcd is briefly slow.

## Error budget

At a 99.95 % monthly write-availability SLO (21.6 minutes a month), one unplanned failover costs about 3 to 8 s. The budget allows roughly 150 failovers a month, so failover time is not what threatens the SLO. **etcd quorum loss is**: writes stop for the whole quorum outage plus about 2 s. The `PgfoFailoverBudget` alert (more than 3 promotions in a day) is there to catch a flapping cluster long before it threatens the budget.

## What is not promised

- **Asynchronous mode has no RPO target.** The measurements show why: a crashed primary takes with it whatever WAL had not reached a standby yet. Under replication lag that was thousands of acknowledged writes per failover (`lag-failover`). A frozen agent, or a lease timed from the wrong clock reading, also lets clients on the old primary's side keep getting acks that are later discarded.
- **Availability with one standby gone in synchronous mode.** Writes continue with one standby (`ANY 1`). But if the primary then also fails, no automatic failover happens: the remaining standby cannot prove it has every acknowledged write. That is a deliberate safety choice; see [the runbook](runbook.md#forcing-a-promotion-accepting-data-loss).
