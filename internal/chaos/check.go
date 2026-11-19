// Package chaos runs a write workload against the real cluster while it
// injects faults, then checks what happened: acknowledged writes lost,
// two primaries accepting writes at once, replicas that diverged, and how
// long writes were unavailable.
package chaos

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// Result is one iteration of one scenario. The report is built only from
// these records.
type Result struct {
	Scenario      string    `json:"scenario"`
	Mode          string    `json:"mode"` // sync | async
	Bugs          string    `json:"bugs,omitempty"`
	Iter          int       `json:"iter"`
	At            time.Time `json:"at"`
	OldPrimary    string    `json:"old_primary"`
	NewPrimary    string    `json:"new_primary"`
	Converged     bool      `json:"converged"`
	ConvergeS     float64   `json:"converge_s"`
	RTOms         float64   `json:"rto_ms"` // longest gap between acknowledged writes through the router after the fault
	Attempts      int64     `json:"attempts"`
	Acked         int       `json:"acked"`
	AckedProbe    int       `json:"acked_probe"`
	Lost          int       `json:"lost"`
	LostProbe     int       `json:"lost_probe"`
	DualPrimary   int       `json:"dual_primary_writes"`
	Diverged      int       `json:"diverged_replicas"`
	SyncCancelled int64     `json:"sync_cancelled"`
	Failovers     int       `json:"failovers"`
	Note          string    `json:"note,omitempty"`
}

// Ack is one write the database acknowledged (COMMIT returned success with
// no "canceling wait for synchronous replication" warning).
type Ack struct {
	ID    int64
	Node  string    // which server committed it (from current_setting('cluster_name'))
	Probe bool      // written directly to a node, not through the router
	Send  time.Time // just before the INSERT was sent
	Ack   time.Time // when the client saw it succeed
}

// Lost returns the acknowledged IDs missing from the final primary.
func Lost(acks []Ack, present map[int64]bool) []int64 {
	var lost []int64
	for _, a := range acks {
		if !present[a.ID] {
			lost = append(lost, a.ID)
		}
	}
	sort.Slice(lost, func(i, j int) bool { return lost[i] < lost[j] })
	return lost
}

// DualPrimary counts split-brain writes. All clients run in one process,
// so Send and Ack times come from one monotonic clock and give a strict
// real-time order. For nodes A and B where A acknowledged a write before B
// did (A was primary first), any write A acknowledged that was *sent after*
// B had already acknowledged one was accepted while B was demonstrably the
// primary. That is two primaries accepting writes at once.
//
// A write sent to A before B's first ack and acknowledged later is not
// counted: it may have committed on A before the failover.
func DualPrimary(acks []Ack) (int, string) {
	first := map[string]time.Time{}
	for _, a := range acks {
		if t, ok := first[a.Node]; !ok || a.Ack.Before(t) {
			first[a.Node] = a.Ack
		}
	}
	n := 0
	detail := ""
	for _, a := range acks {
		for other, t := range first {
			if other == a.Node || !first[a.Node].Before(t) {
				continue // other became primary before a.Node, or is a.Node
			}
			if a.Send.After(t) {
				if n == 0 {
					detail = fmt.Sprintf("%s acked write %d sent %v after %s's first ack", a.Node, a.ID, a.Send.Sub(t).Round(time.Millisecond), other)
				}
				n++
				break
			}
		}
	}
	return n, detail
}

// MaxGap is the longest stretch, starting at or after from, during which no
// write sent through the router was acknowledged: the write outage as a
// client sees it. The window runs from the last ack before `from` (or
// `from` itself) to the first ack after the gap.
func MaxGap(acks []Ack, from, to time.Time) time.Duration {
	var ts []time.Time
	for _, a := range acks {
		if !a.Probe {
			ts = append(ts, a.Ack)
		}
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i].Before(ts[j]) })
	prev := from
	for _, t := range ts {
		if !t.After(from) {
			prev = t
		}
	}
	var gap time.Duration
	for _, t := range ts {
		if !t.After(from) || t.After(to) {
			continue
		}
		if d := t.Sub(prev); d > gap {
			gap = d
		}
		prev = t
	}
	if d := to.Sub(prev); d > gap {
		gap = d
	}
	return gap
}

// Percentile by nearest rank. With 20 samples p99 is the maximum.
func Percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	rank := int(math.Ceil(p / 100 * float64(len(s))))
	if rank < 1 {
		rank = 1
	}
	return s[rank-1]
}
