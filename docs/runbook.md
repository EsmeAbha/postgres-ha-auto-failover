# Runbook: pg-failover

For the on-call engineer. Every command here exists; the alert names match `deploy/alerts.yml`.

Cluster layout in the test setup (`pgfo up`): clients on `127.0.0.1:16005` (the router), etcd on `16011-16013`, agent APIs on `16041-16043`. With other ports, pass `--etcd` and `--name` to the CLI.

## First look, whatever the page says

```sh
pgfo status                         # leader, every node's role, LSN, lag, lease left
curl -s 127.0.0.1:16041/status | jq '.events[-10:]'   # what node1's agent did recently, and why
curl -s 127.0.0.1:16041/status | jq .last_decision     # why a standby is (not) promoting itself
```

`status` reads etcd. If it fails, etcd has lost quorum: go to [etcd has lost quorum](#etcd-has-lost-quorum).

What healthy looks like: one `primary` holding the leader key with a lease above 3 s, and two `standby` rows with `FOLLOWING` = the leader, `STREAMING` = true and lag in kilobytes.

## Alert: PgfoNoPrimary (no node reports a writable primary for 30 s)

Expected during a failover for up to the RTO (measured p99: see README results). Past 30 s, something is stuck.

1. `pgfo status`. Is the leader key empty?
   - **Empty, standbys show `STREAMING=false`**: the election is waiting. Read `last_decision` on each standby:
     - `only 1 of 2 required standbys report`: a second node is down or cannot reach etcd. This is deliberate: in synchronous mode the only copy of the last acknowledged commit may be on the silent node, so promoting without it could lose data. Bring that node (or its agent) back. If it is gone for good and you accept losing whatever only it had, see [forcing a promotion](#forcing-a-promotion-accepting-data-loss).
     - `X still reports a running primary`: an old primary's agent still sees its Postgres as writable. It fences itself within one lease TTL. If it does not, its fencer is broken: kill that Postgres by hand (`pg_ctl -D <data> stop -m immediate`, or `kill -9` the postmaster).
     - `handover target ... not reporting`: a switchover target died mid-switchover. The handover record expires after 15 s and a normal election follows.
   - **Set, but the leader is not `primary`**: the new leader is promoting. `pg_ctl promote` waits up to 30 s; check that node's `postgres.log`.
2. Is the cluster paused (`paused: true`)? Then nothing fails over by design. `pgfo resume` when maintenance is done.

## Alert: PgfoReplicationLagHigh (a standby is > 64 MiB behind for 2 min)

- In synchronous mode (`ANY 1`), a single lagging standby is harmless for durability: commits wait for the faster one. If **both** lag, commit latency goes up.
- Check the standby's `postgres.log` for `could not receive data from WAL stream` (network), or disk I/O on the standby.
- A standby that has not streamed for 10 s is rewound automatically (the agent logs `assuming diverged history, will pg_rewind`). If `pg_rewind` fails twice, the agent re-clones the node with `pg_basebackup`. Both show up in `/status` events.

## Alert: PgfoLeaseLow (the leader's lease has < 2 s left)

The leader is struggling to reach etcd. If this continues, the leader **fences itself**: it kills its own Postgres, the clients disconnect, and a standby takes over. That is the intended behaviour. Look at etcd health (`etcdctl endpoint health --cluster`) and the network between the leader and etcd.

## Alert: PgfoFenced (an agent fenced its Postgres)

Every fence is logged with its reason (`FENCE: ...` in the agent log and `/status` events). The reasons, and what each means:

| Reason | Meaning |
|---|---|
| `lease no longer certainly valid by local clock` | Leader lost etcd for longer than TTL - margin. The fence worked as designed. |
| `local postgres not answering` | The primary did not answer 2 probes in a row (crash, freeze, out of memory). |
| `stray primary: X holds the leader key` | A node came back still writable after someone else was promoted. It is killed, then rewound. |
| `running primary but nobody holds the leader key` | Same, during an election. |

After a fence the node rejoins on its own: release the key, `pg_rewind` from the new primary, start as a standby. Nothing to do unless it fails to rejoin within a minute.

## etcd has lost quorum

Expected behaviour (measured in the `etcd-quorum-loss` scenario): **writes stop**. The primary cannot renew its lease, so it fences itself after TTL - margin (4 s). No standby can be promoted either, because nobody can take the leader key. This trades availability for safety: no second primary can appear while nobody can see the lock.

1. Restore etcd quorum (restart the members that died; `etcdctl member list`).
2. As soon as a majority is back, the standbys elect the most caught-up one, and the old primary rejoins with `pg_rewind`. Nothing manual is needed.

Losing **one** etcd member out of three changes nothing: no failover, no write outage (measured in `etcd-member-kill`).

## Planned maintenance

- **Switchover** (no data loss, about 2 to 4 s without writes): `pgfo switchover`, or `pgfo switchover --to node3`. The primary stops cleanly; its walsenders ship everything up to the shutdown checkpoint; only the target may take over, and only once it has replayed that checkpoint. Refused if the target is not a healthy standby streaming from the primary.
- **Pause automatic failover** (for example, to restart Postgres by hand on the primary): `pgfo pause` ... `pgfo resume`. While paused, a dead primary is **not** replaced. Lease fencing stays on: a leader that loses etcd still fences itself.

## Forcing a promotion, accepting data loss

There is no `--force` in the CLI, deliberately. If one node is permanently gone and the survivors refuse to elect (`only 1 of 2 required standbys report`), the decision to accept losing whatever only that node had belongs to a human:

1. `pgfo pause`.
2. Stop the dead node's agent for good, and remove its member key if it lingers: `etcdctl del /pgfo/<cluster>/members/<node>`.
3. Change the surviving agents' config to a 2-node `nodes` list (so `Required` becomes 1), restart them, `pgfo resume`.

## Cleaning up a test machine

`make clean-procs` (or `scripts/cleanup.sh`) kills every agent, router, etcd and Postgres process a test run left behind, and prints how many are left (should be 0).
