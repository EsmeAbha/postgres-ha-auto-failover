package ha

import (
	"strings"
	"testing"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/clock"
)

var t0 = time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)

func TestLeaseFencesBeforeEtcdCanExpire(t *testing.T) {
	c := clock.NewFake(t0)
	l := NewLease(5*time.Second, time.Second, Bugs{})
	l.Granted(c.Now(), 5*time.Second)
	if err := l.BecomeLeader(c.Now()); err != nil {
		t.Fatal(err)
	}
	// Keepalives every second, each taking 200 ms to come back.
	for i := 0; i < 5; i++ {
		sent := c.Now()
		c.Advance(200 * time.Millisecond)
		l.KeepAliveOK(sent, c.Now(), 5*time.Second)
		c.Advance(800 * time.Millisecond)
		if a := l.Check(c.Now()); a != None {
			t.Fatalf("renewed lease fenced at step %d", i)
		}
	}
	lastSent := c.Now().Add(-time.Second)
	// etcd now loses us (partition). Earliest etcd-side expiry is lastSent+TTL.
	etcdEarliest := lastSent.Add(5 * time.Second)
	var fencedAt time.Time
	for i := 0; i < 200; i++ {
		c.Advance(50 * time.Millisecond)
		if l.Check(c.Now()) == Fence {
			fencedAt = c.Now()
			break
		}
	}
	if fencedAt.IsZero() {
		t.Fatal("never fenced")
	}
	if !fencedAt.Before(etcdEarliest) {
		t.Fatalf("fenced at %v, not before earliest etcd expiry %v", fencedAt.Sub(t0), etcdEarliest.Sub(t0))
	}
	if etcdEarliest.Sub(fencedAt) > time.Second+50*time.Millisecond {
		t.Fatalf("fenced too early: %v before expiry", etcdEarliest.Sub(fencedAt))
	}
	if l.Role() != Fenced || l.Fences() != 1 {
		t.Fatalf("role %v fences %d", l.Role(), l.Fences())
	}
	// A fenced agent cannot lead again until it has released.
	l.Granted(c.Now(), 5*time.Second)
	if err := l.BecomeLeader(c.Now()); err == nil {
		t.Fatal("fenced agent became leader without releasing")
	}
	l.Released()
	if err := l.BecomeLeader(c.Now()); err != nil {
		t.Fatal(err)
	}
}

// The deliberate bug: with a slow etcd link (2 s one way), measuring from
// the response time makes the agent fence after etcd may have expired it.
func TestLeaseFromRecvTimeBugFencesTooLate(t *testing.T) {
	for _, bug := range []bool{false, true} {
		c := clock.NewFake(t0)
		l := NewLease(5*time.Second, time.Second, Bugs{LeaseFromRecvTime: bug})
		l.Granted(c.Now(), 5*time.Second)
		_ = l.BecomeLeader(c.Now())
		sent := c.Now()
		c.Advance(4 * time.Second) // 2 s each way
		l.KeepAliveOK(sent, c.Now(), 5*time.Second)
		// etcd received it at sent+2s, so it expires at sent+7s at the earliest
		// it could; but the guaranteed bound we can rely on is sent+5s.
		bound := sent.Add(5 * time.Second)
		for l.Check(c.Now()) == None {
			c.Advance(50 * time.Millisecond)
		}
		late := !c.Now().Before(bound)
		if late != bug {
			t.Fatalf("bug=%v: fenced at +%v, bound +%v", bug, c.Now().Sub(sent), bound.Sub(sent))
		}
	}
}

func TestBecomeLeaderRefusesExpiredLease(t *testing.T) {
	c := clock.NewFake(t0)
	l := NewLease(5*time.Second, time.Second, Bugs{})
	l.Granted(c.Now(), 5*time.Second)
	c.Advance(4500 * time.Millisecond) // past TTL-margin
	if err := l.BecomeLeader(c.Now()); err == nil {
		t.Fatal("became leader on a lease that may have expired")
	}
}

func TestStepDownAndSkipFencingBug(t *testing.T) {
	for _, bug := range []bool{false, true} {
		c := clock.NewFake(t0)
		l := NewLease(5*time.Second, time.Second, Bugs{SkipFencing: bug})
		l.Granted(c.Now(), 5*time.Second)
		_ = l.BecomeLeader(c.Now())
		a := l.StepDown()
		if (a == Fence) == bug {
			t.Fatalf("bug=%v: StepDown action %v", bug, a)
		}
		if l.Role() == Leader {
			t.Fatal("still leader after StepDown")
		}
		// Nothing to do for a non-leader.
		if l.StepDown() != None || l.Check(c.Now().Add(time.Hour)) != None {
			t.Fatal("non-leader asked to fence")
		}
	}
}

func m(name string, lsn uint64) Member {
	return Member{Name: name, Healthy: true, InRecovery: true, LSN: lsn}
}

func TestElectPicksMostCaughtUp(t *testing.T) {
	ms := []Member{m("node1", 100), m("node3", 300), m("node2", 200)}
	for _, self := range []string{"node1", "node2", "node3"} {
		d := Elect(Election{Self: self, Members: ms, Required: 2})
		if d.Best != "node3" || d.Promote != (self == "node3") {
			t.Fatalf("self=%s: %+v", self, d)
		}
	}
	// Tie: lowest name wins, deterministically.
	d := Elect(Election{Self: "node2", Members: []Member{m("node3", 5), m("node2", 5)}, Required: 2})
	if !d.Promote || d.Best != "node2" {
		t.Fatalf("tie: %+v", d)
	}
}

func TestElectPromoteIgnoresLSNBug(t *testing.T) {
	ms := []Member{m("node1", 100), m("node3", 300)}
	d := Elect(Election{Self: "node1", Members: ms, Required: 2, Bugs: Bugs{PromoteIgnoresLSN: true}})
	if !d.Promote || d.Best != "node1" {
		t.Fatalf("bug should pick lowest name: %+v", d)
	}
}

func TestElectWaitsForStandbysToStopStreaming(t *testing.T) {
	streaming := m("node3", 300)
	streaming.Receiving, streaming.Following = true, "node1"
	ms := []Member{m("node2", 200), streaming}
	d := Elect(Election{Self: "node2", Members: ms, Required: 2})
	if d.Promote || !strings.Contains(d.Reason, "still streaming") {
		t.Fatalf("promoted while a standby streams from the old primary: %+v", d)
	}
	// The bug ignores it and promotes the stale view.
	d = Elect(Election{Self: "node3", Members: ms, Required: 2, Bugs: Bugs{NoReplicaFence: true}})
	if !d.Promote {
		t.Fatalf("bug should promote: %+v", d)
	}
}

func TestElectNeedsQuorumOfReports(t *testing.T) {
	// node3 is silent: it might be the only standby that acked the last
	// commit, so node2 must not promote itself.
	d := Elect(Election{Self: "node2", Members: []Member{m("node2", 200)}, Required: 2})
	if d.Promote {
		t.Fatalf("promoted with 1 of 2 reports: %+v", d)
	}
	sick := m("node3", 900)
	sick.Healthy = false
	d = Elect(Election{Self: "node2", Members: []Member{m("node2", 200), sick}, Required: 2})
	if d.Promote {
		t.Fatalf("an unhealthy member counted as a report: %+v", d)
	}
}

func TestElectRefusesWhileOldPrimaryRuns(t *testing.T) {
	old := Member{Name: "node1", Healthy: true, InRecovery: false, LSN: 500}
	d := Elect(Election{Self: "node2", Members: []Member{old, m("node2", 400), m("node3", 400)}, Required: 2})
	if d.Promote {
		t.Fatalf("promoted while old primary still running: %+v", d)
	}
}

func TestElectHandover(t *testing.T) {
	h := &Handover{From: "node1", To: "node2", LSN: 400}
	ms := []Member{m("node2", 500), m("node3", 500)}
	ms[0].ReplayLSN, ms[1].ReplayLSN = 400, 500
	if d := Elect(Election{Self: "node3", Members: ms, Required: 2, Handover: h}); d.Promote {
		t.Fatalf("non-target promoted during switchover: %+v", d)
	}
	if d := Elect(Election{Self: "node2", Members: ms, Required: 2, Handover: h}); d.Promote {
		t.Fatalf("target promoted before replaying the shutdown checkpoint: %+v", d)
	}
	ms[0].ReplayLSN = 520
	if d := Elect(Election{Self: "node2", Members: ms, Required: 2, Handover: h}); !d.Promote {
		t.Fatalf("caught-up target not promoted: %+v", d)
	}
}

func TestDetectorThreshold(t *testing.T) {
	d := Detector{Threshold: 3}
	for i, want := range []bool{false, false, true, true} {
		if got := d.Observe(false); got != want {
			t.Fatalf("fail %d: down=%v", i, got)
		}
	}
	if d.Observe(true) || d.Fails() != 0 {
		t.Fatal("success did not reset")
	}
}

func TestParseBugsGate(t *testing.T) {
	t.Setenv("PGFO_ALLOW_BUGS", "")
	if _, err := ParseBugs("skip-fencing"); err == nil {
		t.Fatal("bugs accepted without PGFO_ALLOW_BUGS=1")
	}
	t.Setenv("PGFO_ALLOW_BUGS", "1")
	b, err := ParseBugs("skip-fencing,promote-ignores-lsn")
	if err != nil || !b.SkipFencing || !b.PromoteIgnoresLSN || b.String() != "promote-ignores-lsn,skip-fencing" {
		t.Fatalf("%+v %v", b, err)
	}
	if _, err := ParseBugs("nope"); err == nil {
		t.Fatal("unknown bug accepted")
	}
}
