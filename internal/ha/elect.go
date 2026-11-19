package ha

import (
	"fmt"
	"sort"
)

// Member is what each agent publishes about its node, as seen in etcd.
type Member struct {
	Name       string `json:"name"`
	Healthy    bool   `json:"healthy"`     // Postgres answered the last probe
	InRecovery bool   `json:"in_recovery"` // it is a standby
	Receiving  bool   `json:"receiving"`   // a WAL receiver process exists
	Streaming  bool   `json:"streaming"`   // ... and it is in state "streaming"
	Following  string `json:"following"`   // leader it is configured to stream from; "" = none
	LSN        uint64 `json:"lsn"`         // flushed WAL position (standby: max(receive, replay))
	ReplayLSN  uint64 `json:"replay_lsn"`  // end of the last WAL record replayed (standby)
	Timeline   int    `json:"timeline"`
	NoFailover bool   `json:"no_failover,omitempty"`
}

// Handover is written by the old leader during a planned switchover.
type Handover struct {
	From string `json:"from"`
	To   string `json:"to"`
	LSN  uint64 `json:"lsn"` // the old primary's shutdown checkpoint
}

// Election is the input to Elect: everything a would-be leader knows.
type Election struct {
	Self     string
	Members  []Member // live members (member key present in etcd)
	Required int      // how many fenced standbys must report; see Elect
	Handover *Handover
	Bugs     Bugs
}

// Decision is Elect's verdict.
type Decision struct {
	Promote bool   // Self should try to take the leader key
	Best    string // who should be leader, if anyone yet
	Reason  string
}

// Elect decides whether Self should try to become leader, once there is no
// leader key. The rules, and why:
//
//  1. Every live standby must have stopped streaming from the old primary
//     (Receiving=false, Following=""). Until then the old primary, if it is
//     still running but cut off from etcd, can keep getting synchronous
//     acks, and LSNs keep moving. Once they have all stopped, the LSNs they
//     report are final.
//  2. At least Required such fenced standbys must report. With
//     synchronous_standby_names = 'ANY 1 (others)' on N nodes, an
//     acknowledged commit is on the primary plus at least one standby, so any
//     N-1 nodes include one that has it. Required is N-1. Fewer reports means
//     the only node holding an acked write may be the silent one, so we wait.
//  3. The candidate is the reporter with the highest LSN (ties: lowest name),
//     so it has every acknowledged write.
//  4. During a planned switchover only the named target may take over, and
//     only once it has the old primary's shutdown checkpoint.
func Elect(e Election) Decision {
	var reporters []Member
	for _, m := range e.Members {
		if m.Healthy && !m.InRecovery {
			// A live agent still reports a running primary. Its own lease
			// check will fence it within one TTL; promoting now would make two.
			return Decision{Reason: m.Name + " still reports a running primary"}
		}
		if !m.Healthy || !m.InRecovery || m.NoFailover {
			continue
		}
		if m.Receiving || m.Following != "" {
			if !e.Bugs.NoReplicaFence {
				return Decision{Reason: fmt.Sprintf("%s still streaming from %q", m.Name, m.Following)}
			}
		}
		reporters = append(reporters, m)
	}
	if len(reporters) < e.Required {
		return Decision{Reason: fmt.Sprintf("only %d of %d required standbys report", len(reporters), e.Required)}
	}
	if h := e.Handover; h != nil {
		for _, m := range reporters {
			if m.Name == h.To {
				// h.LSN is where the shutdown checkpoint record starts; replay
				// LSN is the end of the last record replayed, so ">" means
				// the target has replayed that whole record.
				if m.ReplayLSN <= h.LSN {
					return Decision{Best: h.To, Reason: fmt.Sprintf("handover target replayed %d, needs > %d", m.ReplayLSN, h.LSN)}
				}
				return Decision{Promote: e.Self == h.To, Best: h.To, Reason: "switchover target caught up"}
			}
		}
		return Decision{Reason: "switchover target " + h.To + " not reporting"}
	}
	sort.Slice(reporters, func(i, j int) bool {
		a, b := reporters[i], reporters[j]
		if !e.Bugs.PromoteIgnoresLSN && a.LSN != b.LSN {
			return a.LSN > b.LSN
		}
		return a.Name < b.Name
	})
	best := reporters[0]
	return Decision{Promote: best.Name == e.Self, Best: best.Name,
		Reason: fmt.Sprintf("best of %d standbys: %s at %d", len(reporters), best.Name, best.LSN)}
}

// Detector turns a stream of probe results into healthy/unhealthy with a
// threshold, so one slow probe does not trigger a failover.
type Detector struct {
	Threshold int
	fails     int
}

// Observe records one probe and returns true if the target is now
// considered down.
func (d *Detector) Observe(ok bool) bool {
	if ok {
		d.fails = 0
		return false
	}
	d.fails++
	return d.fails >= d.Threshold
}

func (d *Detector) Fails() int { return d.fails }
