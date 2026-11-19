# Postmortem: the first rejoin after a failover failed in pg_rewind

**Date:** 2026-11-19 · **Severity:** would have been high in production: the old primary could not rejoin, so the cluster stayed one failure from losing its write quorum · **Status:** fixed

## Summary

The very first real failover worked: node1's postmaster was killed with `kill -9` and node2 was promoted 1.5 s later. But node1 then failed to rejoin as a standby. `pg_rewind` exited with:

```
pg_rewind: error: could not fetch file list: ERROR:  could not load library
  "/home/.../pgbin/usr/lib/postgresql/16/lib/llvmjit.so": libLLVM-17.so.1: cannot open shared object file
```

## What happened

`pg_rewind` asks the source server (the new primary) for its file list with a query over `pg_ls_dir` and friends. That query was costly enough for the planner to decide to JIT-compile it. Postgres then tried to load `llvmjit.so`, which needs `libLLVM-17.so.1`.

This repo's Postgres binaries are not installed with apt: they are unpacked with `apt download` + `dpkg -x`, because the WSL machine has no root. `postgresql-16` is unpacked, but its `libllvm17` dependency is not, so `llvmjit.so` is present and its library is missing. Ordinary queries never cost enough to trigger JIT, so nothing had failed until this one.

## Why it was not caught earlier

The smoke test before the first failover (initdb, start, `SELECT version()`) never ran a query expensive enough to JIT. Failover is the only path that runs `pg_rewind`, so the first failover was the first time this code ran.

## Fix

`jit = off` in the base configuration (`internal/pg/pg.go`). JIT does nothing useful for an HA test cluster, and an error in the rejoin path is far more costly than any speed-up. With it off, every later failover in the chaos runs rejoined the old primary with `pg_rewind` (see the results table: every run converged).

## Lessons

- A rejoin path that only runs after a failure needs to be exercised on purpose. The chaos harness now waits for full convergence after every fault: the old primary back as a streaming standby. A rejoin failure shows up as `converged=false` and stops the scenario.
- Relocated binaries (dpkg -x, tarballs) do not bring dependencies. List what is missing with `ldd` on every shared object, not only on `postgres`.
