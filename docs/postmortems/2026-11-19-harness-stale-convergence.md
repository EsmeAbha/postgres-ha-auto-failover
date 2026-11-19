# Postmortem: the chaos harness checked a dead node for lost writes

**Date:** 2026-11-19 · **Severity:** a harness bug; it made a run fail, but it could equally have made a bad run pass · **Status:** fixed

## Summary

The first `kill-primary` iteration reported `new=node1` (the node it had just killed) and failed while reading the final row set: `dial tcp 127.0.0.1:16031: connect: connection refused`.

## What happened

After injecting a fault, the harness waits for the cluster to "converge": one leader holding the key and reporting itself `primary`, and every other node a streaming standby of it. It read that state from etcd. The fault was injected at T; the harness's first etcd read came a few milliseconds later, before node1's agent had noticed its Postgres was dead. The member records in etcd still described the healthy cluster from before T, so the check passed at once, naming node1 as the converged primary.

## Why it matters beyond this failure

The same mistake could have hidden a real failure: a check that passes on old data proves nothing. With bad luck, lost writes would be compared against a stale primary.

## Fix

`WaitConvergedSince(t)`: ignore any member record published before `t`, where `t` is 2 s after the fault injection returns (4 agent ticks, longer than the 1 s the failure detector needs). Every agent republishes every 500 ms, so a healthy cluster passes within a tick of `t`.

## Lessons

- In any check built on a distributed view, ask "how old is this?". Each member record carries an `updated` timestamp for this reason.
