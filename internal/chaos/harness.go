//go:build linux

package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sort"
	"syscall"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/cluster"
	"github.com/jackc/pgx/v5"
)

type Options struct {
	Cluster  cluster.Options
	Scenario string
	Runs     int
	Out      string // JSONL file to append results to
	Log      *log.Logger
}

type Harness struct {
	opt Options
	c   *cluster.Cluster
	sc  Scenario
	log *log.Logger
}

// Scenario is one kind of fault.
type Scenario struct {
	Name   string
	Desc   string
	Warmup time.Duration
	Pad    int           // payload bytes per write
	Pause  time.Duration // between writes per router writer
	// PromoteDelay > 0: every promotion in this cluster takes that much
	// longer (see cluster.Options.PromoteDelay).
	PromoteDelay time.Duration
	// Inject applies the fault, waits for whatever the fault needs, and
	// undoes it. old is the primary when the fault starts.
	Inject func(h *Harness, old string, iter int) (note string, err error)
}

func Scenarios() []Scenario {
	return []Scenario{
		{Name: "kill-primary", Desc: "kill -9 the primary's postmaster", Inject: func(h *Harness, old string, _ int) (string, error) {
			return "", h.c.KillPostmaster(old)
		}},
		{Name: "freeze-primary", Desc: "SIGSTOP every process of the primary's Postgres; SIGCONT after a new primary is up and the old lease has expired", Inject: func(h *Harness, old string, _ int) (string, error) {
			h.c.FreezePG(old)
			note := h.waitNewPrimary(old, 30*time.Second)
			time.Sleep(h.opt.Cluster.TTL)
			h.c.ThawPG(old)
			return note, nil
		}},
		{Name: "freeze-node", Desc: "SIGSTOP the primary's Postgres and its agent together (a frozen VM); SIGCONT both after failover", Inject: func(h *Harness, old string, _ int) (string, error) {
			_ = h.c.SignalAgent(old, syscall.SIGSTOP)
			h.c.FreezePG(old)
			note := h.waitNewPrimary(old, 30*time.Second)
			time.Sleep(time.Second)
			h.c.ThawPG(old)
			_ = h.c.SignalAgent(old, syscall.SIGCONT)
			return note, nil
		}},
		{Name: "freeze-agent", Desc: "SIGSTOP only the primary's agent (Postgres keeps running); SIGCONT after failover", Inject: func(h *Harness, old string, _ int) (string, error) {
			_ = h.c.SignalAgent(old, syscall.SIGSTOP)
			note := h.waitNewPrimary(old, 30*time.Second)
			time.Sleep(2 * time.Second)
			_ = h.c.SignalAgent(old, syscall.SIGCONT)
			return note, nil
		}},
		{Name: "partition-primary", Desc: "blackhole every network path of the primary (replication both ways, router, its etcd links) for 15 s; a client on its side keeps writing to it", Inject: func(h *Harness, old string, _ int) (string, error) {
			h.c.Partition(old, true)
			note := h.waitNewPrimary(old, 30*time.Second)
			time.Sleep(15*time.Second - h.since())
			h.c.Partition(old, false)
			return note, nil
		}},
		{Name: "etcd-slow-partition", Desc: "delay etcd's replies to the primary's agent by 3.5 s; 1.5 s later drop its requests (replies still arrive) for 15 s. The agent must time its lease from when it sent the last renewal, not from when the slow reply came back", Inject: func(h *Harness, old string, _ int) (string, error) {
			for _, l := range h.c.EtcdLinksOf(old) {
				l.SetDelay(3500*time.Millisecond, 0)
			}
			time.Sleep(1500 * time.Millisecond)
			for _, l := range h.c.EtcdLinksOf(old) {
				l.SetBlackholeDir(true, false)
			}
			note := h.waitNewPrimary(old, 30*time.Second)
			time.Sleep(15*time.Second - h.since())
			for _, l := range h.c.EtcdLinksOf(old) {
				l.Reset()
			}
			return note, nil
		}},
		{Name: "etcd-member-kill", Desc: "kill -9 one etcd member for 8 s, then restart it. Expect no failover", Inject: func(h *Harness, old string, iter int) (string, error) {
			k := iter%cluster.N + 1
			h.c.KillEtcd(k)
			time.Sleep(8 * time.Second)
			return fmt.Sprintf("killed etcd%d", k), h.c.StartEtcd(k)
		}},
		{Name: "etcd-quorum-loss", Desc: "kill -9 two of three etcd members for 12 s (> lease TTL), then restart them. Expect the primary to fence itself and no second primary", Inject: func(h *Harness, old string, iter int) (string, error) {
			a := iter%cluster.N + 1
			b := a%cluster.N + 1
			h.c.KillEtcd(a)
			h.c.KillEtcd(b)
			time.Sleep(12 * time.Second)
			if err := h.c.StartEtcd(a); err != nil {
				return "", err
			}
			return fmt.Sprintf("killed etcd%d+etcd%d", a, b), h.c.StartEtcd(b)
		}},
		{Name: "lag-failover", Desc: "cap the WAL stream to the lower-named standby at 40 KB/s and to the other at 400 KB/s, write 1.5 KB rows flat out for 8 s, then kill -9 the primary", Warmup: 8 * time.Second, Pad: 1500, Pause: 0,
			Inject: func(h *Harness, old string, _ int) (string, error) {
				return "", h.c.KillPostmaster(old)
			}},
		{Name: "switchover", Desc: "planned switchover via etcd request under write load", Inject: func(h *Harness, old string, _ int) (string, error) {
			if err := h.c.DCS.RequestSwitchover("", 30*time.Second); err != nil {
				return "", err
			}
			return h.waitNewPrimary(old, 30*time.Second), nil
		}},
		{Name: "slow-promote", Desc: "every promotion takes 5 s, longer than lease TTL - margin (4 s); kill -9 the primary. Expect exactly one promotion",
			PromoteDelay: 5 * time.Second,
			Inject: func(h *Harness, old string, _ int) (string, error) {
				return "", h.c.KillPostmaster(old)
			}},
	}
}

func FindScenario(name string) (Scenario, bool) {
	for _, s := range Scenarios() {
		if s.Name == name {
			return s, true
		}
	}
	return Scenario{}, false
}

var faultAt time.Time

func (h *Harness) since() time.Duration { return time.Since(faultAt) }

// waitNewPrimary waits until a node other than old is a healthy primary.
func (h *Harness) waitNewPrimary(old string, d time.Duration) string {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if s, err := h.c.DCS.Snapshot(); err == nil && s.Leader != "" && s.Leader != old {
			if st, ok := s.Members[s.Leader]; ok && st.Role == "primary" {
				return fmt.Sprintf("new primary %s after %.1fs", s.Leader, h.since().Seconds())
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return "no new primary within " + d.String()
}

// setupLag throttles the replication links into the primary.
func (h *Harness) setupLag(primary string) {
	var standbys []string
	for i := 1; i <= cluster.N; i++ {
		if n := cluster.NodeName(i); n != primary {
			standbys = append(standbys, n)
		}
	}
	sort.Strings(standbys)
	h.c.PGLinkTo(cluster.NodeIndex(standbys[0]), primary).SetRate(40<<10, 0)
	h.c.PGLinkTo(cluster.NodeIndex(standbys[1]), primary).SetRate(400<<10, 0)
}

func Run(opt Options) error {
	sc, ok := FindScenario(opt.Scenario)
	if !ok {
		return fmt.Errorf("unknown scenario %q", opt.Scenario)
	}
	if sc.Warmup == 0 {
		sc.Warmup = 3 * time.Second
	}
	if sc.Pause == 0 && sc.Pad == 0 {
		sc.Pause = 5 * time.Millisecond
	}
	if sc.PromoteDelay > 0 {
		opt.Cluster.PromoteDelay = sc.PromoteDelay
	}
	h := &Harness{opt: opt, sc: sc, log: opt.Log}
	h.log.Printf("== %s (%s, bugs=%q): starting cluster", sc.Name, mode(opt.Cluster.Sync), opt.Cluster.Bugs)
	c, err := cluster.Up(opt.Cluster, 120*time.Second)
	if err != nil {
		return err
	}
	h.c = c
	defer c.Down()
	if err := h.exec(c.RouterDSN(), `CREATE TABLE IF NOT EXISTS writes (id bigint PRIMARY KEY, src text, pad text)`); err != nil {
		return err
	}
	out, err := os.OpenFile(opt.Out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer out.Close()
	for i := 1; i <= opt.Runs; i++ {
		r := h.iteration(i)
		b, _ := json.Marshal(r)
		fmt.Fprintln(out, string(b))
		h.log.Printf("%s/%s #%d: old=%s new=%s rto=%.0fms acked=%d+%d lost=%d+%d dual=%d diverged=%d failovers=%d converged=%v %s",
			r.Scenario, r.Mode, r.Iter, r.OldPrimary, r.NewPrimary, r.RTOms, r.Acked, r.AckedProbe, r.Lost, r.LostProbe,
			r.DualPrimary, r.Diverged, r.Failovers, r.Converged, r.Note)
		if !r.Converged {
			h.log.Printf("cluster did not converge; stopping this scenario")
			break
		}
	}
	return nil
}

func mode(sync bool) string {
	if sync {
		return "sync"
	}
	return "async"
}

func (h *Harness) exec(dsn, sql string, args ...any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, sql, args...)
	return err
}

func (h *Harness) iteration(i int) Result {
	c := h.c
	r := Result{Scenario: h.sc.Name, Mode: mode(h.opt.Cluster.Sync), Bugs: h.opt.Cluster.Bugs, Iter: i, At: time.Now()}
	old, err := c.WaitConverged(90 * time.Second)
	if err != nil {
		r.Note = "not converged before fault: " + err.Error()
		return r
	}
	r.OldPrimary = old
	c.ResetLinks()
	before, _ := c.DCS.Snapshot()
	_ = h.exec(c.RouterDSN(), `TRUNCATE writes`)

	lo := int64(i) * 1_000_000_000
	w := NewWorkload(lo, 400_000, "pgfo-"+h.opt.Cluster.Name+"-")
	for k := 0; k < 4; k++ {
		w.Writer(c.RouterDSN(), "router", h.sc.Pad, h.sc.Pause, "")
	}
	// A client next to each node writing straight to it: on the far side
	// of a partition it keeps trying the old primary, which is how we see
	// two primaries accepting writes.
	for k := 1; k <= cluster.N; k++ {
		n := cluster.NodeName(k)
		w.Writer(c.DirectDSN(n), "probe", 0, 20*time.Millisecond, n)
	}
	if h.sc.Name == "lag-failover" {
		h.setupLag(old)
	}
	time.Sleep(h.sc.Warmup)

	faultAt = time.Now()
	note, err := h.sc.Inject(h, old, i)
	r.Note = note
	if err != nil {
		r.Note += " inject error: " + err.Error()
	}
	// Reports older than 2 s after the fault ends may predate its detection.
	newP, err := c.WaitConvergedSince(time.Now().Add(2*time.Second), 120*time.Second)
	r.ConvergeS = time.Since(faultAt).Seconds()
	c.ResetLinks()
	if err != nil {
		r.Note += " " + err.Error()
		w.Stop()
		return r
	}
	r.Converged, r.NewPrimary = true, newP
	time.Sleep(2 * time.Second) // writes after recovery, so the outage window closes
	end := time.Now()
	acks := w.Stop()
	r.Attempts, r.SyncCancelled = w.attempts.Load(), w.syncCancelled.Load()
	if w.Full() {
		r.Note += " (ack buffer full)"
	}
	after, _ := c.DCS.Snapshot()
	if before != nil && after != nil {
		r.Failovers = after.History.Count - before.History.Count
	}
	r.RTOms = float64(MaxGap(acks, faultAt, end).Milliseconds())

	present, counts, err := h.collect(newP, lo, lo+1_000_000_000)
	if err != nil {
		r.Note += " collect: " + err.Error()
		r.Converged = false
		return r
	}
	var router, probe []Ack
	for _, a := range acks {
		if a.Probe {
			probe = append(probe, a)
		} else {
			router = append(router, a)
		}
	}
	r.Acked, r.AckedProbe = len(router), len(probe)
	r.Lost, r.LostProbe = len(Lost(router, present)), len(Lost(probe, present))
	var detail string
	r.DualPrimary, detail = DualPrimary(acks)
	if detail != "" {
		r.Note += " split-brain: " + detail
	}
	for n, cnt := range counts {
		if cnt != counts[newP] {
			r.Diverged++
			r.Note += fmt.Sprintf(" %s has %d rows, primary %d", n, cnt, counts[newP])
		}
	}
	return r
}

// collect waits for every standby to replay everything the primary has,
// then reads the IDs on the primary and the row count on every node.
func (h *Harness) collect(primary string, lo, hi int64) (map[int64]bool, map[string]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pc, err := pgx.Connect(ctx, h.c.DirectDSN(primary))
	if err != nil {
		return nil, nil, err
	}
	defer pc.Close(context.Background())
	var target string
	if err := pc.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&target); err != nil {
		return nil, nil, err
	}
	present := map[int64]bool{}
	rows, err := pc.Query(ctx, `SELECT id FROM writes WHERE id >= $1 AND id < $2`, lo, hi)
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, nil, err
		}
		present[id] = true
	}
	rows.Close()
	counts := map[string]int64{primary: int64(len(present))}
	for k := 1; k <= cluster.N; k++ {
		n := cluster.NodeName(k)
		if n == primary {
			continue
		}
		sc, err := pgx.Connect(ctx, h.c.DirectDSN(n))
		if err != nil {
			return nil, nil, err
		}
		for {
			var ok bool
			if err := sc.QueryRow(ctx, `SELECT coalesce(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)`, target).Scan(&ok); err != nil {
				sc.Close(context.Background())
				return nil, nil, fmt.Errorf("%s replay: %w", n, err)
			}
			if ok {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		var cnt int64
		err = sc.QueryRow(ctx, `SELECT count(*) FROM writes WHERE id >= $1 AND id < $2`, lo, hi).Scan(&cnt)
		sc.Close(context.Background())
		if err != nil {
			return nil, nil, err
		}
		counts[n] = cnt
	}
	return present, counts, nil
}
