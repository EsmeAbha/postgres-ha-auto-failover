//go:build linux

// Command pgfo is the pg-failover agent, router, CLI and chaos harness.
//
//	pgfo agent --config node1.json      run the HA agent beside one Postgres
//	pgfo router [flags]                 TCP proxy that follows the leader key
//	pgfo up                             start a local 3-node cluster until Ctrl-C
//	pgfo demo                           start a cluster, kill the primary, switch over, verify
//	pgfo status | switchover [--to n] | pause | resume
//	pgfo chaos --scenario S --runs N --mode sync|async|both [--bugs b]
//	pgfo report --out results/RESULTS.md results/*.jsonl
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/agent"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/chaos"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/clock"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/cluster"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/dcs"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/pg"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/router"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: pgfo <command> [flags]
commands: agent, router, up, demo, status, switchover, pause, resume, chaos, report`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "agent":
		err = runAgent(args)
	case "router":
		err = runRouter(args)
	case "up":
		err = runUp(args)
	case "demo":
		err = runDemo(args)
	case "status":
		err = runStatus(args)
	case "switchover":
		err = runSwitchover(args)
	case "pause", "resume":
		err = runPause(cmd, args)
	case "chaos":
		err = runChaos(args)
	case "report":
		err = runReport(args)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgfo "+cmd+": "+err.Error())
		os.Exit(1)
	}
}

func signalCtx() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func runAgent(args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	path := fs.String("config", "", "agent config JSON")
	fs.Parse(args)
	cfg, err := agent.LoadConfig(*path)
	if err != nil {
		return err
	}
	l := log.New(os.Stderr, cfg.Name+" ", log.Lmicroseconds)
	a, err := agent.New(cfg, clock.Real{}, l)
	if err != nil {
		return err
	}
	ctx, cancel := signalCtx()
	defer cancel()
	return a.Run(ctx)
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func runRouter(args []string) error {
	fs := flag.NewFlagSet("router", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:6432", "client listen address")
	metrics := fs.String("metrics", "", "metrics listen address")
	etcd := fs.String("etcd", "127.0.0.1:2379", "etcd endpoints, comma-separated")
	name := fs.String("cluster", "main", "cluster name")
	stale := fs.Duration("stale", 5*time.Second, "stop routing after etcd is unreachable this long")
	var peers multiFlag
	fs.Var(&peers, "peer", "node=host:port (repeat)")
	fs.Parse(args)
	pm := map[string]string{}
	for _, p := range peers {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			return fmt.Errorf("bad --peer %q", p)
		}
		pm[k] = v
	}
	d, err := dcs.New(strings.Split(*etcd, ","), *name)
	if err != nil {
		return err
	}
	ctx, cancel := signalCtx()
	defer cancel()
	l := log.New(os.Stderr, "router ", log.Lmicroseconds)
	return router.New(router.Config{Listen: *listen, Metrics: *metrics, Peers: pm, Stale: *stale}, d, l).Run(ctx)
}

func home(p string) string { return filepath.Join(os.Getenv("HOME"), p) }

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// clusterFlags are shared by up, demo and chaos.
func clusterFlags(fs *flag.FlagSet) func() cluster.Options {
	runDir := fs.String("run-dir", "/tmp/pgfo", "where data, logs and sockets go (wiped on start)")
	base := fs.Int("base", 16000, "port base (see internal/cluster for the layout)")
	name := fs.String("name", "main", "cluster name (etcd prefix)")
	async := fs.Bool("async", false, "asynchronous replication (default: synchronous, ANY 1)")
	ttl := fs.Duration("ttl", 5*time.Second, "leader lease TTL")
	return func() cluster.Options {
		self, _ := os.Executable()
		return cluster.Options{RunDir: *runDir, Base: *base, Name: *name, Sync: !*async, TTL: *ttl,
			PGBin:   envOr("PGFO_PG_BIN", home("pgbin/usr/lib/postgresql/16/bin")),
			PGLib:   envOr("PGFO_PG_LIB", home("pgbin/usr/lib/x86_64-linux-gnu")),
			EtcdBin: envOr("PGFO_ETCD", home("etcd-bin/etcd")),
			Self:    self, Log: log.New(os.Stderr, "", log.Ltime)}
	}
}

func runUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	opts := clusterFlags(fs)
	fs.Parse(args)
	o := opts()
	c, err := cluster.Up(o, 120*time.Second)
	if err != nil {
		return err
	}
	defer c.Down()
	fmt.Printf("cluster up (%s). Clients: psql \"%s\"\n", map[bool]string{true: "sync", false: "async"}[o.Sync], c.RouterDSN())
	fmt.Printf("agent APIs: http://127.0.0.1:%d/status  (and :%d, :%d)\n", o.API(1), o.API(2), o.API(3))
	fmt.Printf("CLI: pgfo status --base %d --name %s\nCtrl-C to stop and clean up.\n", o.Base, o.Name)
	printStatus(c.DCS)
	ctx, cancel := signalCtx()
	defer cancel()
	<-ctx.Done()
	return nil
}

func runDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	opts := clusterFlags(fs)
	fs.Parse(args)
	o := opts()
	o.Name = "demo"
	l := log.New(os.Stdout, "", log.Ltime)
	o.Log = l
	out := filepath.Join(o.RunDir + "-results.jsonl")
	_ = os.Remove(out)
	for _, s := range []string{"kill-primary", "switchover"} {
		if err := chaos.Run(chaos.Options{Cluster: o, Scenario: s, Runs: 2, Out: out, Log: l}); err != nil {
			return err
		}
	}
	fmt.Println()
	return chaos.Report([]string{out}, os.Stdout)
}

func cliDCS(fs *flag.FlagSet, args []string) (*dcs.Client, error) {
	base := fs.Int("base", 16000, "port base of the cluster")
	name := fs.String("name", "main", "cluster name")
	etcd := fs.String("etcd", "", "etcd endpoints (default: from --base)")
	fs.Parse(args)
	eps := *etcd
	if eps == "" {
		o := cluster.Options{Base: *base}
		eps = fmt.Sprintf("127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d", o.EtcdClient(1), o.EtcdClient(2), o.EtcdClient(3))
	}
	d, err := dcs.New(strings.Split(eps, ","), *name)
	if err == nil {
		d.Timeout = 3 * time.Second
	}
	return d, err
}

func runStatus(args []string) error {
	d, err := cliDCS(flag.NewFlagSet("status", flag.ExitOnError), args)
	if err != nil {
		return err
	}
	defer d.Close()
	return printStatus(d)
}

func printStatus(d *dcs.Client) error {
	s, err := d.Snapshot()
	if err != nil {
		return err
	}
	fmt.Printf("leader: %q  paused: %v  promotions: %d", s.Leader, s.Paused, s.History.Count)
	if !s.History.Last.IsZero() {
		fmt.Printf("  last: %s %s->%s %s ago", s.History.LastKind, s.History.LastFrom, s.History.LastTo, time.Since(s.History.Last).Round(time.Second))
	}
	fmt.Println()
	var names []string
	for n := range s.Members {
		names = append(names, n)
	}
	sort.Strings(names)
	var leaderLSN uint64
	if st, ok := s.Members[s.Leader]; ok {
		leaderLSN = st.LSN
	}
	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tROLE\tLSN\tLAG\tFOLLOWING\tSTREAMING\tLEASE\tAPI")
	for _, n := range names {
		st := s.Members[n]
		lag := "-"
		if n != s.Leader && leaderLSN >= st.LSN && st.InRecovery {
			lag = fmt.Sprintf("%d B", leaderLSN-st.LSN)
		}
		lease := "-"
		if st.LeaseLeft > 0 {
			lease = fmt.Sprintf("%.1fs", st.LeaseLeft)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%v\t%s\t%s\n", n, st.Role, pg.FormatLSN(st.LSN), lag, st.Following, st.Receiving, lease, st.API)
	}
	return tw.Flush()
}

func runSwitchover(args []string) error {
	fs := flag.NewFlagSet("switchover", flag.ExitOnError)
	to := fs.String("to", "", "target standby (default: the most caught-up)")
	d, err := cliDCS(fs, args)
	if err != nil {
		return err
	}
	defer d.Close()
	before, err := d.Snapshot()
	if err != nil {
		return err
	}
	if before.Leader == "" {
		return fmt.Errorf("no leader")
	}
	if err := d.RequestSwitchover(*to, 30*time.Second); err != nil {
		return err
	}
	fmt.Printf("switchover requested from %s\n", before.Leader)
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
		s, err := d.Snapshot()
		if err != nil {
			continue
		}
		if L, _ := cluster.Converged(s); L != "" && L != before.Leader {
			fmt.Printf("new primary: %s\n", L)
			return printStatus(d)
		}
		if s.Switchover == nil && s.Handover == nil && s.Leader == before.Leader {
			return fmt.Errorf("switchover refused by %s (see its /status events)", before.Leader)
		}
	}
	return fmt.Errorf("switchover did not finish in 45s")
}

func runPause(cmd string, args []string) error {
	d, err := cliDCS(flag.NewFlagSet(cmd, flag.ExitOnError), args)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.SetPause(cmd == "pause"); err != nil {
		return err
	}
	fmt.Printf("automatic failover %sd\n", cmd)
	return nil
}

func runChaos(args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	opts := clusterFlags(fs)
	scen := fs.String("scenario", "kill-primary", "scenario name, or 'all'")
	runs := fs.Int("runs", 20, "iterations per scenario and mode")
	modeF := fs.String("mode", "both", "sync, async or both")
	bugs := fs.String("bugs", "", "deliberate bugs to enable (needs PGFO_ALLOW_BUGS=1)")
	out := fs.String("out", "results/runs.jsonl", "append results here")
	fs.Parse(args)
	if *bugs != "" {
		os.Setenv("PGFO_ALLOW_BUGS", "1")
	}
	var names []string
	if *scen == "all" {
		for _, s := range chaos.Scenarios() {
			names = append(names, s.Name)
		}
	} else {
		names = strings.Split(*scen, ",")
	}
	var modes []bool
	switch *modeF {
	case "sync":
		modes = []bool{true}
	case "async":
		modes = []bool{false}
	default:
		modes = []bool{true, false}
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}
	for _, n := range names {
		for _, m := range modes {
			o := opts()
			o.Sync, o.Bugs, o.Name = m, *bugs, "chaos"
			if err := chaos.Run(chaos.Options{Cluster: o, Scenario: n, Runs: *runs, Out: *out, Log: o.Log}); err != nil {
				return fmt.Errorf("%s: %w", n, err)
			}
		}
	}
	return nil
}

func runReport(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	out := fs.String("out", "", "write markdown here (default stdout)")
	check := fs.Bool("check", false, "exit 1 if any sync-mode run of the correct build lost a write, had two primaries or did not converge")
	fs.Parse(args)
	if *check {
		if err := chaos.Check(fs.Args()); err != nil {
			return err
		}
		fmt.Println("check passed")
		return nil
	}
	w := os.Stdout
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	return chaos.Report(fs.Args(), w)
}
