//go:build linux

// Package agent runs beside one Postgres node. It holds an etcd lease,
// publishes the node's state, takes the leader key when the rules in
// package ha say so, fences its own Postgres when it can no longer be sure
// it is the leader, and brings the node back as a standby (pg_rewind or
// pg_basebackup) after a failover.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/clock"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/dcs"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/ha"
	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/pg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Probe is one look at the local Postgres.
type Probe struct {
	Running    bool              `json:"running"` // postmaster process alive
	OK         bool              `json:"ok"`      // answered the probe query
	InRecovery bool              `json:"in_recovery"`
	LSN        uint64            `json:"lsn"`
	ReplayLSN  uint64            `json:"replay_lsn"`
	Receiving  bool              `json:"receiving"`
	Streaming  bool              `json:"streaming"`
	Timeline   int               `json:"timeline"`
	Lag        map[string]int64  `json:"lag,omitempty"`
	Sync       map[string]string `json:"sync,omitempty"`
	Err        string            `json:"err,omitempty"`
}

type Event struct {
	At  time.Time `json:"at"`
	Msg string    `json:"msg"`
}

type Agent struct {
	cfg  Config
	clk  clock.Clock
	bugs ha.Bugs
	pg   *pg.Instance
	dcs  *dcs.Client
	log  *log.Logger
	conn *pgx.Conn // main loop only

	fenceMu sync.Mutex

	mu              sync.Mutex
	lease           *ha.Lease
	leaseID         clientv3.LeaseID
	det             ha.Detector
	down            bool
	probe           Probe
	snap            *dcs.Snapshot
	etcdOK          time.Time
	etcdErr         string
	dyn             pg.Dynamic
	dynWritten      bool
	following       string
	lastLeader      string
	needsRewind     bool
	rewindFails     int
	fencedAt        time.Time
	repointedAt     time.Time
	lastReceivingAt time.Time
	lastDecision    string
	promoteAt       time.Time // when we asked Postgres to promote; zero if no promotion is in flight
	promoteKind     string
	promoteFrom     string
	events          []Event
	counters        map[string]int
}

func New(cfg Config, clk clock.Clock, logger *log.Logger) (*Agent, error) {
	bugs, err := ha.ParseBugs(cfg.Bugs)
	if err != nil {
		return nil, err
	}
	d, err := dcs.New(cfg.Etcd, cfg.Cluster)
	if err != nil {
		return nil, err
	}
	inst := &pg.Instance{Title: "pgfo-" + cfg.Cluster + "-" + cfg.Name, BinDir: cfg.PGBin, LibDir: cfg.PGLib,
		DataDir: cfg.DataDir, SockDir: cfg.SockDir, LogFile: cfg.PGLog, Port: cfg.Port}
	a := &Agent{cfg: cfg, clk: clk, bugs: bugs, pg: inst, dcs: d, log: logger,
		lease:    ha.NewLease(cfg.TTL.D(), cfg.Margin.D(), bugs),
		det:      ha.Detector{Threshold: cfg.FailThreshold},
		counters: map[string]int{}}
	// After an agent restart we do not know this node's history unless it is
	// a running standby, so assume a rewind is needed before following.
	a.needsRewind = inst.HasData() && !(inst.Running() && inst.IsStandbyConfigured())
	if bugs != (ha.Bugs{}) {
		a.event("DELIBERATE BUGS ENABLED: " + bugs.String())
	}
	return a, nil
}

func (a *Agent) event(msg string) {
	a.log.Print(msg)
	a.mu.Lock()
	a.events = append(a.events, Event{At: time.Now(), Msg: msg})
	if len(a.events) > 50 {
		a.events = a.events[len(a.events)-50:]
	}
	a.mu.Unlock()
}

func (a *Agent) count(k string) {
	a.mu.Lock()
	a.counters[k]++
	a.mu.Unlock()
}

// Run starts the fencer, the API and the main loop until ctx is done.
func (a *Agent) Run(ctx context.Context) error {
	a.event(fmt.Sprintf("agent %s starting (ttl=%v margin=%v tick=%v sync=%v)", a.cfg.Name, a.cfg.TTL.D(), a.cfg.Margin.D(), a.cfg.Tick.D(), a.cfg.Sync))
	go a.fencer(ctx)
	if a.cfg.API != "" {
		go func() {
			if err := a.serveAPI(ctx); err != nil {
				a.log.Printf("api: %v", err)
			}
		}()
	}
	t := time.NewTicker(a.cfg.Tick.D())
	defer t.Stop()
	for {
		a.step()
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// fencer runs on its own goroutine so a main loop that is blocked on etcd
// or on a slow pg_ctl can never delay the fence.
func (a *Agent) fencer(ctx context.Context) {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		a.mu.Lock()
		act := a.lease.Check(a.clk.Now())
		a.mu.Unlock()
		if act == ha.Fence {
			a.fenceNow("lease no longer certainly valid by local clock")
		}
	}
}

// fenceNow kills the local Postgres. It must not block on the network.
func (a *Agent) fenceNow(why string) {
	a.fenceMu.Lock()
	defer a.fenceMu.Unlock()
	n, err := a.pg.Kill()
	a.mu.Lock()
	a.needsRewind = true
	a.fencedAt = a.clk.Now()
	a.promoteAt = time.Time{}
	a.counters["fences"]++
	a.mu.Unlock()
	msg := fmt.Sprintf("FENCE: %s; SIGKILLed %d postgres processes", why, n)
	if err != nil {
		msg += ": " + err.Error()
	}
	a.event(msg)
}

func (a *Agent) applyFence(act ha.Action, why string) {
	if act == ha.Fence {
		a.fenceNow(why)
	} else {
		a.event("stepped down without fencing (" + why + ")")
	}
}

func pgCtx(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// doProbe asks the local Postgres what it is. One round trip, 1 s budget.
func (a *Agent) doProbe() Probe {
	p := Probe{Running: a.pg.Running()}
	if !p.Running {
		a.closeConn()
		p.Err = "postmaster not running"
		return p
	}
	ctx, cancel := pgCtx(time.Second)
	defer cancel()
	if a.conn == nil {
		cfg, err := pgx.ParseConfig(fmt.Sprintf("host=127.0.0.1 port=%d user=postgres dbname=postgres connect_timeout=1 application_name=pgfo-agent", a.cfg.Port))
		if err != nil {
			p.Err = err.Error()
			return p
		}
		// On timeout, close the socket rather than send a cancel request.
		cfg.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
			return &pgconn.DeadlineContextWatcherHandler{Conn: c.Conn()}
		}
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			p.Err = err.Error()
			return p
		}
		a.conn = conn
	}
	var lsn, replay, recv, streaming int64
	var tli int32
	err := a.conn.QueryRow(ctx, `SELECT pg_is_in_recovery(),
		CASE WHEN pg_is_in_recovery()
		  THEN (greatest(coalesce(pg_last_wal_receive_lsn(),'0/0'), coalesce(pg_last_wal_replay_lsn(),'0/0')) - '0/0'::pg_lsn)::bigint
		  ELSE (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint END,
		(coalesce(pg_last_wal_replay_lsn(),'0/0') - '0/0'::pg_lsn)::bigint,
		(SELECT count(*) FROM pg_stat_wal_receiver),
		(SELECT count(*) FROM pg_stat_wal_receiver WHERE status = 'streaming'),
		(SELECT timeline_id FROM pg_control_checkpoint())`).Scan(&p.InRecovery, &lsn, &replay, &recv, &streaming, &tli)
	if err != nil {
		a.closeConn()
		p.Err = err.Error()
		return p
	}
	p.OK, p.LSN, p.ReplayLSN, p.Receiving, p.Streaming, p.Timeline = true, uint64(lsn), uint64(replay), recv > 0, streaming > 0, int(tli)
	if !p.InRecovery {
		rows, err := a.conn.Query(ctx, `SELECT application_name, (pg_current_wal_lsn() - coalesce(flush_lsn,'0/0'))::bigint, sync_state FROM pg_stat_replication`)
		if err == nil {
			p.Lag, p.Sync = map[string]int64{}, map[string]string{}
			for rows.Next() {
				var n, s string
				var l int64
				if rows.Scan(&n, &l, &s) == nil {
					p.Lag[n], p.Sync[n] = l, s
				}
			}
			rows.Close()
		}
	}
	return p
}

func (a *Agent) closeConn() {
	if a.conn != nil {
		ctx, cancel := pgCtx(100 * time.Millisecond)
		_ = a.conn.Close(ctx)
		cancel()
		a.conn = nil
	}
}

func (a *Agent) syncNames() string {
	if !a.cfg.Sync {
		return ""
	}
	var others []string
	for _, n := range a.cfg.Nodes {
		if n != a.cfg.Name {
			others = append(others, n)
		}
	}
	return "ANY 1 (" + strings.Join(others, ", ") + ")"
}

// setDynamic writes pgfo.conf if it changed, and reloads a running server.
func (a *Agent) setDynamic(upstream string, syncNames string) error {
	d := pg.Dynamic{AppName: a.cfg.Name, SyncNames: syncNames}
	if upstream != "" {
		h, p, err := a.cfg.peer(upstream)
		if err != nil {
			return err
		}
		d.PrimaryHost, d.PrimaryPort = h, p
	}
	a.mu.Lock()
	same := a.dynWritten && a.dyn == d
	a.mu.Unlock()
	if same {
		return nil
	}
	if err := a.pg.WriteDynamic(d); err != nil {
		return err
	}
	a.mu.Lock()
	a.dyn, a.dynWritten, a.following = d, true, upstream
	a.mu.Unlock()
	if a.pg.Running() {
		ctx, cancel := pgCtx(5 * time.Second)
		defer cancel()
		return a.pg.Reload(ctx)
	}
	return nil
}

func (a *Agent) step() {
	pr := a.doProbe()
	a.mu.Lock()
	a.probe = pr
	a.down = a.det.Observe(pr.OK)
	if pr.Streaming {
		a.lastReceivingAt = a.clk.Now()
	}
	a.mu.Unlock()

	if !a.session() {
		return
	}
	snap, err := a.dcs.Snapshot()
	if err != nil {
		a.etcdDown(err)
		return
	}
	a.mu.Lock()
	a.snap, a.etcdOK, a.etcdErr = snap, time.Now(), ""
	a.mu.Unlock()
	a.publish(pr)
	a.decide(pr, snap)
}

// session keeps our etcd lease alive. Returns false if etcd is unreachable.
func (a *Agent) session() bool {
	a.mu.Lock()
	id := a.leaseID
	a.mu.Unlock()
	if id == 0 {
		sent := a.clk.Now()
		nid, err := a.dcs.Grant(a.cfg.TTL.D())
		if err != nil {
			a.etcdDown(err)
			return false
		}
		a.mu.Lock()
		a.leaseID = nid
		a.lease.Granted(sent, a.cfg.TTL.D())
		a.mu.Unlock()
		return true
	}
	sent := a.clk.Now()
	ttl, err := a.dcs.KeepAlive(id, a.cfg.TTL.D()-a.cfg.Margin.D())
	recv := a.clk.Now()
	if errors.Is(err, dcs.ErrLeaseGone) {
		a.mu.Lock()
		act := a.lease.StepDown()
		a.leaseID = 0
		a.mu.Unlock()
		if act == ha.Fence {
			a.fenceNow("etcd says our lease is gone")
		}
		return false
	}
	if err != nil {
		a.etcdDown(err)
		a.count("keepalive_failures")
		return false
	}
	a.mu.Lock()
	a.lease.KeepAliveOK(sent, recv, ttl)
	a.mu.Unlock()
	return true
}

func (a *Agent) etcdDown(err error) {
	a.mu.Lock()
	first := a.etcdErr == ""
	a.etcdErr = err.Error()
	a.mu.Unlock()
	if first {
		a.event("etcd unreachable: " + err.Error())
	}
}

func (a *Agent) publish(pr Probe) {
	a.mu.Lock()
	st := dcs.Status{
		Member: ha.Member{Name: a.cfg.Name, Healthy: pr.OK, InRecovery: pr.InRecovery, Receiving: pr.Receiving, Streaming: pr.Streaming,
			Following: a.following, LSN: pr.LSN, ReplayLSN: pr.ReplayLSN, Timeline: pr.Timeline},
		API: a.cfg.API, LeaseLeft: a.lease.Remaining(a.clk.Now()).Seconds(),
		Lag: pr.Lag, SyncState: pr.Sync, Error: pr.Err, Updated: time.Now(),
	}
	switch {
	case a.lease.Role() == ha.Fenced:
		st.Role = "fenced"
	case !pr.Running:
		st.Role = "stopped"
	case !pr.OK:
		st.Role = "unresponsive"
	case pr.InRecovery:
		st.Role = "standby"
	default:
		st.Role = "primary"
	}
	if st.LeaseLeft < 0 || a.lease.Role() != ha.Leader {
		st.LeaseLeft = 0
	}
	id := a.leaseID
	a.mu.Unlock()
	if err := a.dcs.PutMember(a.cfg.Name, st, id); err != nil {
		a.etcdDown(err)
	}
}

func (a *Agent) decide(pr Probe, snap *dcs.Snapshot) {
	me := a.cfg.Name
	a.mu.Lock()
	role := a.lease.Role()
	id := a.leaseID
	a.mu.Unlock()

	if role == ha.Fenced {
		a.release(snap)
		return
	}
	switch {
	case snap.Leader == me && snap.LeaderLease == id:
		if role != ha.Leader {
			_ = a.dcs.ReleaseLeader(me)
			return
		}
		a.leaderStep(pr, snap)
	case snap.Leader == me:
		// A leader key from an earlier lease of ours (agent restarted).
		a.event("releasing a stale leader key from an earlier session")
		_ = a.dcs.ReleaseLeader(me)
	case snap.Leader != "":
		if role == ha.Leader {
			a.mu.Lock()
			act := a.lease.StepDown()
			a.mu.Unlock()
			a.applyFence(act, snap.Leader+" holds the leader key")
			return
		}
		a.followerStep(pr, snap)
	default:
		if role == ha.Leader {
			a.mu.Lock()
			act := a.lease.StepDown()
			a.mu.Unlock()
			a.applyFence(act, "our leader key vanished")
			return
		}
		a.electionStep(pr, snap)
	}
}

// release finishes a fence: give up the key and the old lease, so that a
// new leader can be elected and we can later follow it.
func (a *Agent) release(snap *dcs.Snapshot) {
	me := a.cfg.Name
	if snap.Leader == me {
		if err := a.dcs.ReleaseLeader(me); err != nil {
			return
		}
	}
	a.mu.Lock()
	id := a.leaseID
	a.mu.Unlock()
	if id != 0 {
		_ = a.dcs.Revoke(id)
	}
	a.mu.Lock()
	a.leaseID = 0
	a.lease.Released()
	a.promoteAt = time.Time{}
	a.mu.Unlock()
	a.event("released leadership after fencing; will rejoin as a standby")
}

func (a *Agent) leaderStep(pr Probe, snap *dcs.Snapshot) {
	me := a.cfg.Name
	a.mu.Lock()
	down := a.down
	a.mu.Unlock()
	if !pr.OK {
		if !down || snap.Paused {
			return
		}
		a.mu.Lock()
		act := a.lease.StepDown()
		a.mu.Unlock()
		a.applyFence(act, "local postgres not answering: "+pr.Err)
		_ = a.dcs.ReleaseLeader(me)
		return
	}
	if pr.InRecovery {
		a.promote(snap)
		return
	}
	a.finishPromotion()
	if err := a.setDynamic("", a.syncNames()); err != nil {
		a.event("config: " + err.Error())
	}
	if snap.Handover != nil && snap.Handover.To == me {
		_ = a.dcs.DeleteHandover()
	}
	if snap.Switchover != nil && !snap.Paused {
		a.switchover(pr, snap)
	}
}

// promoteTimeout bounds how long a promotion may take before the leader
// gives up, fences and lets someone else try.
const promoteTimeout = 30 * time.Second

// promote turns our standby into the primary. The leader key is already
// ours and every other standby has stopped streaming from the old primary.
//
// It only asks Postgres to promote (pg_ctl promote -W) and returns. The
// main loop keeps renewing the lease while Postgres replays what it has
// received and switches timeline; leaderStep calls promote again on every
// tick until the probe shows the promotion done, then finishPromotion.
//
// It used to wait (pg_ctl promote -w) right here, on the main loop, which is
// also the only thing that sends keepalives. A promotion slower than about
// TTL - margin then made the fencer goroutine kill the brand-new primary,
// and the cluster had to elect again: two promotions for one fault.
func (a *Agent) promote(snap *dcs.Snapshot) {
	me := a.cfg.Name
	// synchronous_standby_names goes in before promotion, so the very first
	// commit on the new primary already waits for a standby.
	if err := a.setDynamic("", a.syncNames()); err != nil {
		a.event("promote: config: " + err.Error())
		return
	}
	now := a.clk.Now()
	a.mu.Lock()
	if a.lease.Role() != ha.Leader {
		a.mu.Unlock()
		return
	}
	started := a.promoteAt
	from := a.lastLeader
	a.mu.Unlock()
	if !started.IsZero() {
		if now.Sub(started) < promoteTimeout {
			return // still promoting; the lease keeps being renewed meanwhile
		}
		a.mu.Lock()
		act := a.lease.StepDown()
		a.promoteAt = time.Time{}
		a.mu.Unlock()
		a.applyFence(act, fmt.Sprintf("promotion did not finish within %v", promoteTimeout))
		return
	}
	kind := "failover"
	if snap.Handover != nil && snap.Handover.To == me {
		kind = "switchover"
		from = snap.Handover.From
	}
	ctx, cancel := pgCtx(10 * time.Second)
	err := a.pg.Promote(ctx)
	cancel()
	if err != nil {
		a.event("promote failed: " + err.Error())
		a.mu.Lock()
		act := a.lease.StepDown()
		a.mu.Unlock()
		a.applyFence(act, "promotion failed")
		return
	}
	a.mu.Lock()
	a.promoteAt, a.promoteKind, a.promoteFrom = now, kind, from
	a.mu.Unlock()
	a.event(fmt.Sprintf("promotion requested (%s from %q)", kind, from))
}

// finishPromotion runs once the leader's Postgres has left recovery.
func (a *Agent) finishPromotion() {
	a.mu.Lock()
	started, kind, from := a.promoteAt, a.promoteKind, a.promoteFrom
	a.promoteAt = time.Time{}
	a.mu.Unlock()
	if started.IsZero() {
		return
	}
	a.count("promotions")
	a.event(fmt.Sprintf("PROMOTED to primary (%s from %q) in %v", kind, from, a.clk.Now().Sub(started).Round(time.Millisecond)))
	if err := a.dcs.RecordFailover(from, a.cfg.Name, kind); err != nil {
		a.event("history: " + err.Error())
	}
}

func (a *Agent) followerStep(pr Probe, snap *dcs.Snapshot) {
	L := snap.Leader
	a.mu.Lock()
	a.lastLeader = L
	needsRewind := a.needsRewind
	following := a.following
	repointedAt, lastRecv := a.repointedAt, a.lastReceivingAt
	a.mu.Unlock()
	lm, ok := snap.Members[L]
	if !ok || lm.Role != "primary" || !lm.Healthy || snap.Paused {
		return // wait until the leader's Postgres is promoted and answering
	}
	host, port, err := a.cfg.peer(L)
	if err != nil {
		a.event(err.Error())
		return
	}
	if pr.OK && !pr.InRecovery {
		// Our Postgres accepts writes but someone else is leader.
		a.fenceNow("stray primary: " + L + " holds the leader key")
		return
	}
	if !a.pg.HasData() {
		a.clone(L, host, port)
		return
	}
	if needsRewind {
		if pr.Running {
			ctx, cancel := pgCtx(15 * time.Second)
			if a.pg.Stop(ctx, "fast") != nil {
				_, _ = a.pg.Kill()
			}
			cancel()
		}
		ctx, cancel := pgCtx(120 * time.Second)
		out, err := a.pg.Rewind(ctx, host, port)
		cancel()
		if err != nil {
			a.mu.Lock()
			a.rewindFails++
			fails := a.rewindFails
			a.mu.Unlock()
			a.event(fmt.Sprintf("pg_rewind from %s failed (%d): %v", L, fails, err))
			if fails >= 2 {
				a.clone(L, host, port)
			}
			return
		}
		a.count("rewinds")
		a.event("pg_rewind from " + L + ": " + lastLine(out))
		a.mu.Lock()
		a.needsRewind, a.rewindFails = false, 0
		a.mu.Unlock()
		a.startStandby(L)
		return
	}
	if !pr.Running {
		a.startStandby(L)
		return
	}
	if !pr.OK {
		return
	}
	if following != L {
		// Before following a new leader, make sure we have nothing it lacks:
		// WAL past the point where its timeline forked from ours. Streaming
		// would then fail forever (the WAL receiver restarts in a loop).
		if fork, err := a.forkPoint(host, port); err != nil {
			a.event("fork point of " + L + ": " + err.Error())
			return
		} else if fork > 0 && pr.LSN > fork {
			a.event(fmt.Sprintf("diverged: our WAL ends at %s, past %s's fork point %s; will pg_rewind",
				pg.FormatLSN(pr.LSN), L, pg.FormatLSN(fork)))
			a.mu.Lock()
			a.needsRewind = true
			a.mu.Unlock()
			return
		}
		if err := a.setDynamic(L, ""); err != nil {
			a.event("repoint: " + err.Error())
			return
		}
		a.mu.Lock()
		a.repointedAt = a.clk.Now()
		a.mu.Unlock()
		a.event("following new leader " + L)
		return
	}
	now := a.clk.Now()
	if !pr.Streaming && now.Sub(repointedAt) > 10*time.Second && now.Sub(lastRecv) > 10*time.Second {
		a.event("standby has not streamed from " + L + " for 10s; assuming diverged history, will pg_rewind")
		a.mu.Lock()
		a.needsRewind = true
		a.mu.Unlock()
	}
}

// forkPoint returns where the leader's newest timeline branched off its
// parent (0 if it is still on timeline 1), read from its newest .history
// file. Each line is "<parent tli> TAB <switch lsn> TAB <reason>".
func (a *Agent) forkPoint(host string, port int) (uint64, error) {
	ctx, cancel := pgCtx(2 * time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres connect_timeout=2", host, port))
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.Background())
	var hist *string
	err = conn.QueryRow(ctx, `SELECT pg_read_file('pg_wal/' || f) FROM
		(SELECT max(f) AS f FROM pg_ls_dir('pg_wal') AS f WHERE f LIKE '%.history') s WHERE f IS NOT NULL`).Scan(&hist)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil // timeline 1: no fork yet
	}
	if err != nil {
		return 0, err
	}
	if hist == nil {
		return 0, nil
	}
	return pg.ForkPoint(*hist), nil
}

func lastLine(s string) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	return l[len(l)-1]
}

func (a *Agent) startStandby(upstream string) {
	if err := a.pg.SetStandby(true); err != nil {
		a.event("standby.signal: " + err.Error())
		return
	}
	a.mu.Lock()
	a.dynWritten = false // pg_rewind/pg_basebackup may have copied the source's pgfo.conf
	a.mu.Unlock()
	if err := a.setDynamic(upstream, ""); err != nil {
		a.event("config: " + err.Error())
		return
	}
	ctx, cancel := pgCtx(65 * time.Second)
	defer cancel()
	if err := a.pg.Start(ctx); err != nil {
		a.event("start standby: " + err.Error())
		return
	}
	a.mu.Lock()
	a.repointedAt = a.clk.Now()
	a.mu.Unlock()
	if upstream == "" {
		a.event("started as a standby with no upstream (to report its LSN)")
	} else {
		a.event("started as a standby of " + upstream)
	}
}

func (a *Agent) clone(L, host string, port int) {
	if a.pg.Running() {
		_, _ = a.pg.Kill()
	}
	a.event("pg_basebackup from " + L)
	ctx, cancel := pgCtx(300 * time.Second)
	err := a.pg.BaseBackup(ctx, host, port)
	cancel()
	if err != nil {
		a.event("pg_basebackup failed: " + err.Error())
		return
	}
	a.count("basebackups")
	a.mu.Lock()
	a.needsRewind, a.rewindFails = false, 0
	a.mu.Unlock()
	a.startStandby(L)
}

func (a *Agent) electionStep(pr Probe, snap *dcs.Snapshot) {
	me := a.cfg.Name
	if snap.Paused {
		return
	}
	if !a.pg.HasData() {
		if snap.InitBy == "" {
			a.bootstrap()
		}
		return
	}
	if pr.OK && !pr.InRecovery {
		a.fenceNow("running primary but nobody holds the leader key")
		return
	}
	a.mu.Lock()
	fencedAt := a.fencedAt
	following := a.following
	a.mu.Unlock()
	if !pr.Running {
		// A fenced former primary stays down for a while so that a standby
		// takes over; after that it starts read-only to report its WAL
		// position (needed when the whole cluster restarts).
		if !fencedAt.IsZero() && a.clk.Now().Sub(fencedAt) < a.cfg.RejoinWait.D() {
			return
		}
		a.startStandby("")
		return
	}
	if !pr.OK {
		return
	}
	// Fence the old primary's synchronous acks: stop streaming from it
	// before anyone compares LSNs.
	if !a.bugs.NoReplicaFence && (following != "" || pr.Receiving) {
		if err := a.setDynamic("", ""); err != nil {
			a.event("stop streaming: " + err.Error())
			return
		}
		a.event("no leader: stopped streaming from " + fmt.Sprintf("%q", following))
		return
	}
	var members []ha.Member
	for name, st := range snap.Members {
		if name == me {
			continue
		}
		members = append(members, st.Member)
	}
	members = append(members, ha.Member{Name: me, Healthy: true, InRecovery: true, Receiving: pr.Receiving,
		Following: following, LSN: pr.LSN, ReplayLSN: pr.ReplayLSN})
	sort.Slice(members, func(i, j int) bool { return members[i].Name < members[j].Name })
	d := ha.Elect(ha.Election{Self: me, Members: members, Required: len(a.cfg.Nodes) - 1, Handover: snap.Handover, Bugs: a.bugs})
	a.mu.Lock()
	changed := a.lastDecision != d.Reason
	a.lastDecision = d.Reason
	id := a.leaseID
	a.mu.Unlock()
	if changed {
		a.log.Printf("election: %s", d.Reason)
	}
	if !d.Promote {
		return
	}
	ok, err := a.dcs.AcquireLeader(me, id)
	if err != nil || !ok {
		return
	}
	a.mu.Lock()
	err = a.lease.BecomeLeader(a.clk.Now())
	a.mu.Unlock()
	if err != nil {
		a.event("took leader key but " + err.Error() + "; releasing")
		_ = a.dcs.ReleaseLeader(me)
		return
	}
	a.event("acquired leader key: " + d.Reason)
	a.promote(snap)
}

// bootstrap initializes a brand-new cluster on whichever agent wins the
// initialize key.
func (a *Agent) bootstrap() {
	me := a.cfg.Name
	ok, err := a.dcs.TryInit(me)
	if err != nil || !ok {
		return
	}
	a.event("bootstrapping a new cluster (initdb)")
	ctx, cancel := pgCtx(120 * time.Second)
	defer cancel()
	if err := os.MkdirAll(a.cfg.SockDir, 0o700); err != nil {
		a.event(err.Error())
		return
	}
	if err := a.pg.Initdb(ctx); err != nil {
		a.event("initdb: " + err.Error())
		return
	}
	if err := a.setDynamic("", a.syncNames()); err != nil {
		a.event(err.Error())
		return
	}
	a.mu.Lock()
	id := a.leaseID
	a.mu.Unlock()
	if ok, err := a.dcs.AcquireLeader(me, id); err != nil || !ok {
		a.event(fmt.Sprintf("bootstrap: could not take leader key (%v)", err))
		return
	}
	a.mu.Lock()
	err = a.lease.BecomeLeader(a.clk.Now())
	a.needsRewind = false
	a.mu.Unlock()
	if err != nil {
		_ = a.dcs.ReleaseLeader(me)
		return
	}
	if err := a.pg.Start(ctx); err != nil {
		a.event("bootstrap start: " + err.Error())
		return
	}
	a.event("bootstrapped: primary is up")
}

// switchover hands leadership to a standby without losing anything: stop
// cleanly (walsenders ship WAL up to the shutdown checkpoint and wait for
// the standbys to flush it), then let only the target take over once it
// has replayed that checkpoint.
func (a *Agent) switchover(pr Probe, snap *dcs.Snapshot) {
	me := a.cfg.Name
	sw := snap.Switchover
	target := sw.To
	if target == "" {
		var best *dcs.Status
		for n, st := range snap.Members {
			st := st
			if n != me && st.Healthy && st.InRecovery && st.Following == me && st.Streaming && (best == nil || st.LSN > best.LSN) {
				best = &st
			}
		}
		if best != nil {
			target = best.Name
		}
	}
	st, ok := snap.Members[target]
	if target == "" || target == me || !ok || !st.Healthy || !st.InRecovery || st.Following != me || !st.Streaming {
		a.event(fmt.Sprintf("switchover refused: target %q is not a healthy standby streaming from us", target))
		_ = a.dcs.DeleteSwitchover()
		return
	}
	a.event("switchover to " + target + ": stopping postgres cleanly")
	ctx, cancel := pgCtx(60 * time.Second)
	defer cancel()
	if err := a.pg.Stop(ctx, "fast"); err != nil {
		a.event("switchover: clean stop failed: " + err.Error())
		a.mu.Lock()
		act := a.lease.StepDown()
		a.mu.Unlock()
		a.applyFence(act, "switchover stop failed")
		_ = a.dcs.ReleaseLeader(me)
		return
	}
	cd, err := a.pg.ControlData(ctx)
	if err != nil || cd["Database cluster state"] != "shut down" {
		a.event(fmt.Sprintf("switchover: not cleanly shut down (%v, %q)", err, cd["Database cluster state"]))
		return // next tick: postgres down -> ordinary failover
	}
	lsn, err := pg.ParseLSN(cd["Latest checkpoint location"])
	if err != nil {
		a.event("switchover: " + err.Error())
		return
	}
	if err := a.dcs.Handover(me, ha.Handover{From: me, To: target, LSN: lsn}, 15*time.Second); err != nil {
		a.event("switchover: handover: " + err.Error())
		return
	}
	a.mu.Lock()
	a.lease.Demoted()
	a.needsRewind = false
	a.mu.Unlock()
	a.event(fmt.Sprintf("switchover: handed over to %s at checkpoint %s", target, pg.FormatLSN(lsn)))
	a.startStandby("")
}
