// Package router is a TCP proxy that always forwards new client
// connections to the current primary, as named by the leader key in etcd,
// and cuts every existing connection the moment the primary changes or the
// router loses sight of etcd. Clients see a dropped connection, reconnect,
// and land on the new primary.
package router

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/dcs"
)

type Config struct {
	Listen  string
	Metrics string
	Peers   map[string]string // node -> Postgres host:port as reachable from the router
	Poll    time.Duration
	Stale   time.Duration // stop routing if etcd has not answered for this long (use the lease TTL)
}

type Router struct {
	cfg Config
	dcs *dcs.Client
	log *log.Logger

	mu       sync.Mutex
	target   string // node name, "" = nowhere
	lastOK   time.Time
	conns    map[*pair]struct{}
	switches int64

	accepted atomic.Int64
	refused  atomic.Int64
}

type pair struct {
	client, server net.Conn
	target         string
}

func New(cfg Config, d *dcs.Client, l *log.Logger) *Router {
	if cfg.Poll == 0 {
		cfg.Poll = 100 * time.Millisecond
	}
	return &Router{cfg: cfg, dcs: d, log: l, conns: map[*pair]struct{}{}}
}

func (r *Router) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", r.cfg.Listen)
	if err != nil {
		return err
	}
	go func() { <-ctx.Done(); ln.Close() }()
	go r.watch(ctx)
	if r.cfg.Metrics != "" {
		go r.serveMetrics(ctx)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			continue
		}
		go r.handle(c)
	}
}

// watch polls etcd and decides where new connections go.
func (r *Router) watch(ctx context.Context) {
	t := time.NewTicker(r.cfg.Poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		target := ""
		s, err := r.dcs.Snapshot()
		r.mu.Lock()
		if err == nil {
			r.lastOK = time.Now()
			if st, ok := s.Members[s.Leader]; ok && s.Leader != "" && st.Role == "primary" && st.Healthy {
				target = s.Leader
			}
		} else if time.Since(r.lastOK) < r.cfg.Stale {
			target = r.target // etcd blip: keep the current route for now
		}
		if target != r.target {
			r.log.Printf("route: %q -> %q (closing %d connections)", r.target, target, len(r.conns))
			r.target = target
			r.switches++
			for p := range r.conns {
				if p.target != target {
					p.client.Close()
					p.server.Close()
					delete(r.conns, p)
				}
			}
		}
		r.mu.Unlock()
	}
}

func (r *Router) currentTarget(wait time.Duration) string {
	deadline := time.Now().Add(wait)
	for {
		r.mu.Lock()
		t := r.target
		r.mu.Unlock()
		if t != "" || time.Now().After(deadline) {
			return t
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *Router) handle(c net.Conn) {
	target := r.currentTarget(2 * time.Second)
	addr, ok := r.cfg.Peers[target]
	if target == "" || !ok {
		r.refused.Add(1)
		c.Close()
		return
	}
	s, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		r.refused.Add(1)
		c.Close()
		return
	}
	p := &pair{client: c, server: s, target: target}
	r.mu.Lock()
	if r.target != target { // primary changed while we dialed
		r.mu.Unlock()
		c.Close()
		s.Close()
		r.refused.Add(1)
		return
	}
	r.conns[p] = struct{}{}
	r.mu.Unlock()
	r.accepted.Add(1)
	done := make(chan struct{}, 2)
	cp := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		done <- struct{}{}
	}
	go cp(s, c)
	go cp(c, s)
	<-done
	c.Close()
	s.Close()
	<-done
	r.mu.Lock()
	delete(r.conns, p)
	r.mu.Unlock()
}

func (r *Router) serveMetrics(ctx context.Context) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		metric := func(name, typ, help string, v int64) {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", name, help, name, typ, name, v)
		}
		metric("pgfo_router_active_connections", "gauge", "Client connections being forwarded now.", int64(len(r.conns)))
		metric("pgfo_router_route_changes_total", "counter", "Times the route changed, including to nowhere.", r.switches)
		metric("pgfo_router_accepted_total", "counter", "Client connections forwarded.", r.accepted.Load())
		metric("pgfo_router_refused_total", "counter", "Client connections closed because there was no primary.", r.refused.Load())
		fmt.Fprintf(w, "# HELP pgfo_router_target 1 for the node new connections go to.\n# TYPE pgfo_router_target gauge\n")
		for n := range r.cfg.Peers {
			v := 0
			if n == r.target {
				v = 1
			}
			fmt.Fprintf(w, "pgfo_router_target{node=%q} %d\n", n, v)
		}
	})
	srv := &http.Server{Addr: r.cfg.Metrics, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() { <-ctx.Done(); srv.Close() }()
	_ = srv.ListenAndServe()
}
