//go:build linux

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/ha"
)

// serveAPI exposes:
//
//	GET /status   JSON: this agent's view (probe, lease, leader, members, recent events)
//	GET /metrics  Prometheus text format
//	GET /primary  200 only if this node is the leader with a running primary (for load-balancer health checks)
func (a *Agent) serveAPI(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", a.handleStatus)
	mux.HandleFunc("GET /metrics", a.handleMetrics)
	mux.HandleFunc("GET /primary", func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		ok := a.lease.Role() == ha.Leader && a.probe.OK && !a.probe.InRecovery
		a.mu.Unlock()
		if !ok {
			http.Error(w, "not primary", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "primary")
	})
	ln, err := net.Listen("tcp", a.cfg.API)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	return srv.Serve(ln)
}

func (a *Agent) handleStatus(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	now := a.clk.Now()
	out := map[string]any{
		"name":          a.cfg.Name,
		"role":          a.lease.Role().String(),
		"lease_left_s":  a.lease.Remaining(now).Seconds(),
		"lease_valid":   a.lease.Role() == ha.Leader && a.lease.Valid(now),
		"probe":         a.probe,
		"following":     a.following,
		"needs_rewind":  a.needsRewind,
		"last_decision": a.lastDecision,
		"etcd_error":    a.etcdErr,
		"counters":      a.counters,
		"events":        a.events,
		"bugs":          a.bugs.String(),
	}
	if a.snap != nil {
		out["leader"] = a.snap.Leader
		out["members"] = a.snap.Members
		out["history"] = a.snap.History
		out["paused"] = a.snap.Paused
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (a *Agent) handleMetrics(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.clk.Now()
	var sb strings.Builder
	n := a.cfg.Name
	g := func(name, help, typ string, v float64, labels ...string) {
		lbl := `node="` + n + `"`
		for i := 0; i+1 < len(labels); i += 2 {
			lbl += fmt.Sprintf(`,%s=%q`, labels[i], labels[i+1])
		}
		fmt.Fprintf(&sb, "# HELP %s %s\n# TYPE %s %s\n%s{%s} %g\n", name, help, name, typ, name, lbl, v)
	}
	g("pgfo_pg_up", "Local Postgres answered the last probe.", "gauge", b2f(a.probe.OK))
	g("pgfo_is_primary", "Local Postgres is running read-write.", "gauge", b2f(a.probe.OK && !a.probe.InRecovery))
	g("pgfo_is_leader", "This agent holds the leader key with a valid lease.", "gauge", b2f(a.lease.Role() == ha.Leader))
	leaseOK := a.lease.Role() == ha.Leader && a.lease.Valid(now)
	g("pgfo_lease_valid", "Leader lease is certainly valid by the local clock.", "gauge", b2f(leaseOK))
	rem := a.lease.Remaining(now).Seconds()
	if !leaseOK {
		rem = 0
	}
	g("pgfo_lease_remaining_seconds", "Seconds until this agent must fence itself.", "gauge", rem)
	g("pgfo_wal_lsn_bytes", "WAL position of the local Postgres (flush on a standby).", "gauge", float64(a.probe.LSN))
	g("pgfo_etcd_reachable", "Last etcd round trip succeeded.", "gauge", b2f(a.etcdErr == ""))
	for _, k := range []string{"fences", "promotions", "rewinds", "basebackups", "keepalive_failures"} {
		g("pgfo_"+k+"_total", "Count of "+k+" by this agent.", "counter", float64(a.counters[k]))
	}
	if a.probe.OK && !a.probe.InRecovery {
		names := make([]string, 0, len(a.probe.Lag))
		for s := range a.probe.Lag {
			names = append(names, s)
		}
		sort.Strings(names)
		sb.WriteString("# HELP pgfo_replication_lag_bytes Bytes of WAL the standby has not flushed yet.\n# TYPE pgfo_replication_lag_bytes gauge\n")
		for _, s := range names {
			fmt.Fprintf(&sb, "pgfo_replication_lag_bytes{node=%q,standby=%q,sync_state=%q} %d\n", n, s, a.probe.Sync[s], a.probe.Lag[s])
		}
	}
	if a.snap != nil {
		g("pgfo_failovers_total", "Promotions recorded in etcd (failovers and switchovers), cluster-wide.", "counter", float64(a.snap.History.Count))
		since := 0.0
		if !a.snap.History.Last.IsZero() {
			since = time.Since(a.snap.History.Last).Seconds()
		}
		g("pgfo_seconds_since_last_failover", "Seconds since the last promotion (0 = never).", "gauge", since)
		g("pgfo_paused", "Automatic failover is paused.", "gauge", b2f(a.snap.Paused))
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(sb.String()))
}
