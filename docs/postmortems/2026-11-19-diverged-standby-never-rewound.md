# Postmortem: a diverged standby looked healthy and was never rewound

**Date:** 2026-11-19 · **Severity:** high: a standby stuck forever; in sync mode with the other standby down, writes would block · **Status:** fixed

## Summary

The first runs with deliberate bugs did not end in "lost writes detected". They ended in a cluster that never converged. With `promote-ignores-lsn` in `lag-failover`, the agents promoted the *lagging* standby (node2). The other standby (node3) held WAL that node2 never received. It was told to follow node2 and then sat there indefinitely. The harness timed out after 60 s waiting for node3 to replay node2's WAL. `no-replica-fence` in `freeze-agent` ended the same way.

The bugs were deliberate. The failure to recover from what they caused was not: it was a real gap in the agent.

## What happened

node3's WAL went past the point where node2's new timeline forked off the old one. Postgres cannot stream across that. Every time the WAL receiver connected to node2 and asked for the new timeline, the startup process found the fork behind its own position and stopped it, and then it started again. The agent had a watchdog for exactly this case: "a standby that has not been receiving for 10 s has diverged, so `pg_rewind` it". But the watchdog asked the wrong question. It checked whether `pg_stat_wal_receiver` **had a row** (a WAL receiver process exists), and in a restart loop it almost always does. So the watchdog never fired. The same field fed the harness's "converged" check, so the harness also counted node3 as healthy until it tried to compare data.

## Fix

1. **Check before following, not after.** Before a standby points at a new leader, the agent reads the leader's newest timeline `.history` file (`pg_read_file`) and takes the fork point from it. If the standby's own WAL position is past that point, it has diverged: it is stopped, rewound with `pg_rewind`, and started as a standby. That is now the main defence (`internal/agent: forkPoint`, parser unit-tested in `internal/pg`).
2. **Measure streaming, not existence.** The probe now reports `streaming` (`status = 'streaming'`) separately from `receiving` (any WAL receiver process). The watchdog and the convergence checks use `streaming`. The election fence still uses `receiving`, the more conservative of the two, because for the fence any receiver counts.

With the fix, `promote-ignores-lsn` and `no-replica-fence` are caught by what they actually break: acknowledged writes lost (see the bug table in the README).

## Why the correct build had not hit it

In a correct run, a standby that repoints took part in the election: it stopped streaming before LSNs were compared, and the winner had the highest LSN. So a standby is never ahead of the fork point. The hole needed a wrong promotion, which the deliberate bugs provide, or a standby rejoining with WAL the electorate never saw.

## Lessons

- A health signal must measure the outcome ("is WAL arriving?"), not a proxy for it ("is there a process?").
- Deliberate bugs test the recovery paths as well as the checkers. This one was found because a bug made a path run that correct runs never reach.
