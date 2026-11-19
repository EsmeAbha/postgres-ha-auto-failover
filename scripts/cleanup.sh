#!/usr/bin/env bash
# Kills anything an interrupted run left behind: agents, router, etcd and
# every Postgres process of a pgfo test cluster.
pkill -KILL -f 'pgfo[^ ]* agent --config' 2>/dev/null
pkill -KILL -f 'pgfo[^ ]* router' 2>/dev/null
pkill -KILL -f "$HOME/pgfo-run/" 2>/dev/null
pkill -KILL -f '^postgres: pgfo-' 2>/dev/null
sleep 0.5
left=$(pgrep -f "pgfo[^ ]* agent|pgfo[^ ]* router|$HOME/pgfo-run/|^postgres: pgfo-" | wc -l)
echo "pgfo processes left: $left"
