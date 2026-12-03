//go:build linux

// Package cluster starts and tears down a complete local test cluster:
// three etcd members, three Postgres nodes each with its agent, the client
// router, and a netfault.Link for every network path between them. It is
// used by `pgfo up`, `pgfo demo` and the chaos harness.
package cluster

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/agent"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/dcs"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/netfault"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/pg"
)

type Options struct {
	RunDir  string
	Base    int // port base; see Layout
	Name    string
	Sync    bool
	Bugs    string
	TTL     time.Duration
	PGBin   string
	PGLib   string
	EtcdBin string
	Self    string // path to the pgfo binary
	Log     *log.Logger
	// PromoteDelay > 0 makes every promotion take that much longer: the
	// agents get a pg_ctl wrapper that holds back "promote" (fault for the
	// slow-promote scenario). The harness itself uses the real binaries.
	PromoteDelay time.Duration
}

// Port layout, from Base:
//
//	+5            router (clients connect here)      +6 router metrics
//	+11..+13      etcd client ports                  +21..+23 etcd peer ports
//	+31..+33      Postgres (real ports)              +41..+43 agent HTTP API
//	+100+10s+d    link: node s (0 = router) -> Postgres of node d
//	+200+10s+k    link: node s's agent -> etcd member k
func (o Options) Router() int             { return o.Base + 5 }
func (o Options) RouterMetrics() int      { return o.Base + 6 }
func (o Options) EtcdClient(k int) int    { return o.Base + 10 + k }
func (o Options) EtcdPeer(k int) int      { return o.Base + 20 + k }
func (o Options) PG(i int) int            { return o.Base + 30 + i }
func (o Options) API(i int) int           { return o.Base + 40 + i }
func (o Options) PGLink(src, dst int) int { return o.Base + 100 + 10*src + dst }
func (o Options) EtcdLink(src, k int) int { return o.Base + 200 + 10*src + k }

const N = 3

func NodeName(i int) string { return "node" + strconv.Itoa(i) }

func NodeIndex(name string) int {
	i, _ := strconv.Atoi(strings.TrimPrefix(name, "node"))
	return i
}

type Cluster struct {
	Opt    Options
	DCS    *dcs.Client
	Insts  map[string]*pg.Instance
	Links  map[string]*netfault.Link
	etcd   [N + 1]*exec.Cmd
	agents map[string]*exec.Cmd
	router *exec.Cmd
	log    *log.Logger

	agentPGBin string // o.PGBin, or the slow-promote wrapper directory
}

func (c *Cluster) dir(parts ...string) string {
	return filepath.Join(append([]string{c.Opt.RunDir}, parts...)...)
}

// Up starts everything and waits until the cluster has a primary and two
// streaming standbys.
func Up(o Options, wait time.Duration) (*Cluster, error) {
	if o.TTL == 0 {
		o.TTL = 5 * time.Second
	}
	if o.Name == "" {
		o.Name = "main"
	}
	c := &Cluster{Opt: o, Insts: map[string]*pg.Instance{}, Links: map[string]*netfault.Link{}, agents: map[string]*exec.Cmd{}, log: o.Log}
	Sweep(o.RunDir, o.Name)
	if err := os.RemoveAll(o.RunDir); err != nil {
		return nil, err
	}
	for i := 1; i <= N; i++ {
		if err := os.MkdirAll(c.dir(NodeName(i)), 0o700); err != nil {
			return nil, err
		}
		n := NodeName(i)
		c.Insts[n] = &pg.Instance{Title: "pgfo-" + o.Name + "-" + n, BinDir: o.PGBin, LibDir: o.PGLib,
			DataDir: c.dir(n, "data"), SockDir: c.dir(n), LogFile: c.dir(n, "postgres.log"), Port: o.PG(i)}
	}
	ok := false
	var err error
	defer func() {
		if !ok {
			c.Down()
		}
	}()
	agentBin := o.PGBin
	if o.PromoteDelay > 0 {
		if agentBin, err = slowPromoteBin(c.dir("pgbin-slow-promote"), o.PGBin, o.PromoteDelay); err != nil {
			return nil, err
		}
	}
	c.agentPGBin = agentBin
	for k := 1; k <= N; k++ {
		if err := c.StartEtcd(k); err != nil {
			return nil, err
		}
	}
	if err := c.startLinks(); err != nil {
		return nil, err
	}
	var eps []string
	for k := 1; k <= N; k++ {
		eps = append(eps, fmt.Sprintf("127.0.0.1:%d", o.EtcdClient(k)))
	}
	d, err := dcs.New(eps, o.Name)
	if err != nil {
		return nil, err
	}
	d.Timeout = 2 * time.Second
	c.DCS = d
	if err := c.waitEtcd(30 * time.Second); err != nil {
		return nil, err
	}
	for i := 1; i <= N; i++ {
		if err := c.writeAgentConfig(i); err != nil {
			return nil, err
		}
		if err := c.StartAgent(NodeName(i)); err != nil {
			return nil, err
		}
		if i == 1 {
			time.Sleep(300 * time.Millisecond) // let node1 bootstrap: a deterministic first primary
		}
	}
	if err := c.startRouter(eps); err != nil {
		return nil, err
	}
	if _, err := c.WaitConverged(wait); err != nil {
		return nil, err
	}
	ok = true
	return c, nil
}

func (c *Cluster) child(name, logfile string, env []string, bin string, args ...string) (*exec.Cmd, error) {
	f, err := os.OpenFile(logfile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.Env = append(os.Environ(), env...)
	// Own process group (so SIGSTOP hits only it) and die with the harness.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, err
	}
	go func() { _ = cmd.Wait(); f.Close() }()
	return cmd, nil
}

func (c *Cluster) StartEtcd(k int) error {
	o := c.Opt
	var initial []string
	for j := 1; j <= N; j++ {
		initial = append(initial, fmt.Sprintf("e%d=http://127.0.0.1:%d", j, o.EtcdPeer(j)))
	}
	dir := c.dir(fmt.Sprintf("etcd%d", k))
	cu := fmt.Sprintf("http://127.0.0.1:%d", o.EtcdClient(k))
	pu := fmt.Sprintf("http://127.0.0.1:%d", o.EtcdPeer(k))
	cmd, err := c.child(fmt.Sprintf("etcd%d", k), dir+".log", []string{"ETCD_UNSUPPORTED_ARCH="}, o.EtcdBin,
		"--name", fmt.Sprintf("e%d", k), "--data-dir", dir,
		"--listen-client-urls", cu, "--advertise-client-urls", cu,
		"--listen-peer-urls", pu, "--initial-advertise-peer-urls", pu,
		"--initial-cluster", strings.Join(initial, ","), "--initial-cluster-state", "new",
		"--initial-cluster-token", "pgfo-"+o.Name,
		"--heartbeat-interval", "100", "--election-timeout", "1000",
		"--auto-compaction-mode", "revision", "--auto-compaction-retention", "1000",
		"--quota-backend-bytes", strconv.Itoa(256<<20), "--log-level", "warn")
	if err != nil {
		return err
	}
	c.etcd[k] = cmd
	return nil
}

func (c *Cluster) KillEtcd(k int) {
	if cmd := c.etcd[k]; cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
		time.Sleep(50 * time.Millisecond)
	}
	c.etcd[k] = nil
}

func (c *Cluster) waitEtcd(d time.Duration) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if _, err := c.DCS.Snapshot(); err == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("etcd did not come up in %v", d)
}

func linkName(kind string, src, dst int) string { return fmt.Sprintf("%s:%d->%d", kind, src, dst) }

func (c *Cluster) startLinks() error {
	o := c.Opt
	add := func(name string, listen, target int) error {
		l := &netfault.Link{Name: name, Listen: fmt.Sprintf("127.0.0.1:%d", listen), Target: fmt.Sprintf("127.0.0.1:%d", target)}
		if err := l.Start(); err != nil {
			return fmt.Errorf("link %s: %w", name, err)
		}
		c.Links[name] = l
		return nil
	}
	for s := 0; s <= N; s++ {
		for d := 1; d <= N; d++ {
			if s != d {
				if err := add(linkName("pg", s, d), o.PGLink(s, d), o.PG(d)); err != nil {
					return err
				}
			}
		}
	}
	for s := 1; s <= N; s++ {
		for k := 1; k <= N; k++ {
			if err := add(linkName("etcd", s, k), o.EtcdLink(s, k), o.EtcdClient(k)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Cluster) AgentConfigPath(n string) string { return c.dir(n, "agent.json") }

func (c *Cluster) writeAgentConfig(i int) error {
	o := c.Opt
	n := NodeName(i)
	cfg := agent.Config{Name: n, Cluster: o.Name, Peers: map[string]string{},
		PGBin: c.agentPGBin, PGLib: o.PGLib, DataDir: c.Insts[n].DataDir, SockDir: c.dir(n), PGLog: c.Insts[n].LogFile,
		Port: o.PG(i), API: fmt.Sprintf("127.0.0.1:%d", o.API(i)), Sync: o.Sync, Bugs: o.Bugs,
		TTL: agent.Duration(o.TTL)}
	for j := 1; j <= N; j++ {
		cfg.Nodes = append(cfg.Nodes, NodeName(j))
		if j != i {
			cfg.Peers[NodeName(j)] = fmt.Sprintf("127.0.0.1:%d", o.PGLink(i, j))
		}
		cfg.Etcd = append(cfg.Etcd, fmt.Sprintf("127.0.0.1:%d", o.EtcdLink(i, j)))
	}
	b, _ := json.MarshalIndent(cfg, "", "  ")
	return os.WriteFile(c.AgentConfigPath(n), b, 0o600)
}

func (c *Cluster) StartAgent(n string) error {
	var env []string
	if c.Opt.Bugs != "" {
		env = append(env, "PGFO_ALLOW_BUGS=1")
	}
	cmd, err := c.child(n, c.dir(n, "agent.log"), env, c.Opt.Self, "agent", "--config", c.AgentConfigPath(n))
	if err != nil {
		return err
	}
	c.agents[n] = cmd
	return nil
}

func (c *Cluster) AgentPID(n string) int {
	if cmd := c.agents[n]; cmd != nil && cmd.Process != nil {
		return cmd.Process.Pid
	}
	return 0
}

func (c *Cluster) startRouter(eps []string) error {
	o := c.Opt
	args := []string{"router", "--listen", fmt.Sprintf("127.0.0.1:%d", o.Router()),
		"--metrics", fmt.Sprintf("127.0.0.1:%d", o.RouterMetrics()),
		"--etcd", strings.Join(eps, ","), "--cluster", o.Name, "--stale", o.TTL.String()}
	for d := 1; d <= N; d++ {
		args = append(args, "--peer", fmt.Sprintf("%s=127.0.0.1:%d", NodeName(d), o.PGLink(0, d)))
	}
	cmd, err := c.child("router", c.dir("router.log"), nil, o.Self, args...)
	if err != nil {
		return err
	}
	c.router = cmd
	return nil
}

// Faults ------------------------------------------------------------------

// KillPostmaster is `kill -9` of the node's postmaster.
func (c *Cluster) KillPostmaster(n string) error {
	pid := c.Insts[n].PostmasterPID()
	if pid == 0 {
		return fmt.Errorf("%s: postmaster not running", n)
	}
	return syscall.Kill(pid, syscall.SIGKILL)
}

// FreezePG SIGSTOPs every process of the node's Postgres; ThawPG resumes them.
func (c *Cluster) FreezePG(n string) int { return c.Insts[n].Signal(syscall.SIGSTOP) }
func (c *Cluster) ThawPG(n string) int   { return c.Insts[n].Signal(syscall.SIGCONT) }

func (c *Cluster) SignalAgent(n string, sig syscall.Signal) error {
	pid := c.AgentPID(n)
	if pid == 0 {
		return fmt.Errorf("%s: agent not running", n)
	}
	return syscall.Kill(pid, sig)
}

// Partition cuts (or heals) every network path into and out of node i:
// its replication links both ways, the router's link to it, and its
// agent's links to all three etcd members. The node's own processes keep
// running and can still be reached by a client on the same side.
func (c *Cluster) Partition(n string, on bool) {
	i := NodeIndex(n)
	for name, l := range c.Links {
		var kind string
		var s, d int
		if _, err := fmt.Sscanf(strings.Replace(name, ":", " ", 1), "%s %d->%d", &kind, &s, &d); err != nil {
			continue
		}
		if (kind == "pg" && (s == i || d == i)) || (kind == "etcd" && s == i) {
			l.SetBlackhole(on)
		}
	}
}

// PGLinkTo returns the link a node (or the router, 0) uses to reach node d.
func (c *Cluster) PGLinkTo(src int, dst string) *netfault.Link {
	return c.Links[linkName("pg", src, NodeIndex(dst))]
}

// EtcdLinksOf returns node n's agent's links to the three etcd members.
func (c *Cluster) EtcdLinksOf(n string) []*netfault.Link {
	var out []*netfault.Link
	for k := 1; k <= N; k++ {
		out = append(out, c.Links[linkName("etcd", NodeIndex(n), k)])
	}
	return out
}

func (c *Cluster) ResetLinks() {
	for _, l := range c.Links {
		l.Reset()
	}
}

// State ---------------------------------------------------------------------

// Converged reports whether there is one primary holding the leader key and
// every other node is a healthy standby streaming from it.
func Converged(s *dcs.Snapshot) (string, string) {
	L := s.Leader
	if L == "" {
		return "", "no leader"
	}
	if st, ok := s.Members[L]; !ok || st.Role != "primary" || !st.Healthy {
		return "", "leader " + L + " not a healthy primary"
	}
	for i := 1; i <= N; i++ {
		n := NodeName(i)
		if n == L {
			continue
		}
		st, ok := s.Members[n]
		if !ok || !st.Healthy || !st.InRecovery || st.Following != L || !st.Streaming {
			return "", fmt.Sprintf("%s not streaming from %s (%+v)", n, L, st.Member)
		}
	}
	if s.Handover != nil || s.Switchover != nil {
		return "", "switchover in progress"
	}
	return L, ""
}

func (c *Cluster) WaitConverged(d time.Duration) (string, error) {
	return c.WaitConvergedSince(time.Time{}, d)
}

// WaitConvergedSince ignores member reports published before since, so a
// snapshot taken just after a fault cannot pass on stale state.
func (c *Cluster) WaitConvergedSince(since time.Time, d time.Duration) (string, error) {
	deadline := time.Now().Add(d)
	why := ""
	for time.Now().Before(deadline) {
		s, err := c.DCS.Snapshot()
		if err == nil {
			L, w := Converged(s)
			for n, st := range s.Members {
				if st.Updated.Before(since) {
					L, w = "", n+" has not reported since the fault"
				}
			}
			if L != "" {
				return L, nil
			}
			why = w
		} else {
			why = err.Error()
		}
		time.Sleep(200 * time.Millisecond)
	}
	return "", fmt.Errorf("not converged after %v: %s", d, why)
}

// Leader is the node named by the leader key ("" if none or etcd is down).
func (c *Cluster) Leader() string {
	s, err := c.DCS.Snapshot()
	if err != nil {
		return ""
	}
	return s.Leader
}

func (c *Cluster) DirectDSN(n string) string {
	return fmt.Sprintf("host=127.0.0.1 port=%d user=postgres dbname=postgres", c.Opt.PG(NodeIndex(n)))
}

func (c *Cluster) RouterDSN() string {
	return fmt.Sprintf("host=127.0.0.1 port=%d user=postgres dbname=postgres", c.Opt.Router())
}

// Down stops everything and leaves no process behind.
func (c *Cluster) Down() {
	for _, cmd := range c.agents {
		if cmd.Process != nil {
			_ = syscall.Kill(cmd.Process.Pid, syscall.SIGCONT)
			_ = cmd.Process.Kill()
		}
	}
	if c.router != nil && c.router.Process != nil {
		_ = c.router.Process.Kill()
	}
	for _, in := range c.Insts {
		in.Signal(syscall.SIGCONT)
		_, _ = in.Kill()
	}
	for k := 1; k <= N; k++ {
		c.KillEtcd(k)
	}
	for _, l := range c.Links {
		l.Close()
	}
	if c.DCS != nil {
		_ = c.DCS.Close()
	}
	Sweep(c.Opt.RunDir, c.Opt.Name)
}

// Sweep kills any process left over from an earlier run in runDir: agents,
// etcd and postmasters (by command line) and Postgres children (by title).
func Sweep(runDir, name string) int {
	if runDir == "" {
		return 0
	}
	title := []byte("postgres: pgfo-" + name + "-")
	self, parent := os.Getpid(), os.Getppid()
	killed := 0
	for round := 0; round < 10; round++ {
		var pids []int
		ents, _ := os.ReadDir("/proc")
		for _, e := range ents {
			pid, err := strconv.Atoi(e.Name())
			if err != nil || pid == self || pid == parent {
				continue
			}
			cmd, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
			if err != nil || len(cmd) == 0 {
				continue
			}
			if strings.Contains(string(cmd), runDir+"/") || strings.HasPrefix(string(cmd), string(title)) {
				pids = append(pids, pid)
			}
		}
		if len(pids) == 0 {
			return killed
		}
		sort.Ints(pids)
		for _, p := range pids {
			_ = syscall.Kill(p, syscall.SIGCONT)
			if syscall.Kill(p, syscall.SIGKILL) == nil {
				killed++
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return killed
}

// slowPromoteBin builds a directory that mirrors binDir with symlinks,
// except pg_ctl: a wrapper that delays "promote" by delay. With -W (no wait)
// it returns at once and the promotion happens delay later; otherwise it
// sleeps, then runs the real pg_ctl. Either way the server leaves recovery
// about delay after it was asked to, as when it first has to replay a
// backlog of received WAL or fsync on a slow disk.
func slowPromoteBin(dir, binDir string, delay time.Duration) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	ents, err := os.ReadDir(binDir)
	if err != nil {
		return "", err
	}
	for _, e := range ents {
		if e.Name() == "pg_ctl" {
			continue
		}
		if err := os.Symlink(filepath.Join(binDir, e.Name()), filepath.Join(dir, e.Name())); err != nil && !os.IsExist(err) {
			return "", err
		}
	}
	script := fmt.Sprintf(`#!/bin/sh
# chaos harness: every promotion takes %[2]s longer (scenario slow-promote)
real='%[1]s'
promote=0; nowait=0
for a in "$@"; do
  [ "$a" = promote ] && promote=1
  [ "$a" = -W ] && nowait=1
  [ "$a" = --no-wait ] && nowait=1
done
[ $promote = 1 ] || exec "$real" "$@"
if [ $nowait = 1 ]; then
  ( sleep %[3]s; exec "$real" "$@" ) </dev/null >/dev/null 2>&1 &
  echo "server promoting (delayed %[2]s by the chaos harness)"
  exit 0
fi
sleep %[3]s
exec "$real" "$@"
`, filepath.Join(binDir, "pg_ctl"), delay, strconv.FormatFloat(delay.Seconds(), 'f', 3, 64))
	if err := os.WriteFile(filepath.Join(dir, "pg_ctl"), []byte(script), 0o755); err != nil {
		return "", err
	}
	return dir, nil
}
