package chaos

import (
	"testing"
	"time"
)

var base = time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }

func TestLost(t *testing.T) {
	acks := []Ack{{ID: 3}, {ID: 1}, {ID: 2}}
	got := Lost(acks, map[int64]bool{1: true})
	if len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("%v", got)
	}
}

func TestDualPrimaryCleanFailover(t *testing.T) {
	acks := []Ack{
		{ID: 1, Node: "node1", Send: at(0), Ack: at(5)},
		// Sent to node1 before node2's first ack, acked late: not split brain.
		{ID: 2, Node: "node1", Send: at(90), Ack: at(120)},
		{ID: 3, Node: "node2", Send: at(100), Ack: at(110)},
		{ID: 4, Node: "node2", Send: at(130), Ack: at(140)},
	}
	if n, d := DualPrimary(acks); n != 0 {
		t.Fatalf("clean failover flagged: %d %s", n, d)
	}
}

func TestDualPrimaryDetectsOldPrimaryAcceptingLater(t *testing.T) {
	acks := []Ack{
		{ID: 1, Node: "node1", Send: at(0), Ack: at(5)},
		{ID: 2, Node: "node2", Send: at(100), Ack: at(110)},
		{ID: 3, Node: "node1", Send: at(150), Ack: at(155), Probe: true}, // after node2 was primary
		{ID: 4, Node: "node1", Send: at(160), Ack: at(165), Probe: true},
	}
	n, d := DualPrimary(acks)
	if n != 2 || d == "" {
		t.Fatalf("want 2 split-brain writes, got %d (%s)", n, d)
	}
}

func TestMaxGap(t *testing.T) {
	acks := []Ack{
		{Ack: at(0)}, {Ack: at(10)}, {Ack: at(20)}, // before the fault at 15
		{Ack: at(2020)}, {Ack: at(2030)},
		{Ack: at(2025), Probe: true}, // probes do not count
	}
	if g := MaxGap(acks, at(15), at(3000)); g != 2000*time.Millisecond {
		t.Fatalf("gap %v", g)
	}
	// No ack at all after the fault: the outage lasts to the end.
	if g := MaxGap(acks[:3], at(15), at(1000)); g != 980*time.Millisecond {
		t.Fatalf("gap %v", g)
	}
}

func TestPercentile(t *testing.T) {
	xs := []float64{5, 1, 4, 2, 3}
	if Percentile(xs, 50) != 3 || Percentile(xs, 99) != 5 || Percentile(xs, 0) != 1 {
		t.Fatal("percentile")
	}
}
