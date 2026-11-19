// Package ha holds the decision logic of the failover agent: the leader
// lease and fencing state machine, candidate selection, and the failure
// detector. It does no I/O and takes time from a clock.Clock, so every rule
// here is unit-tested against a fake clock.
package ha

import (
	"fmt"
	"os"
	"strings"
)

// Bugs are deliberate, switchable defects. They exist so the chaos harness
// can show that it catches each one. They are off unless the agent is
// started with --bugs AND the environment variable PGFO_ALLOW_BUGS=1, so a
// production deployment cannot turn one on by accident.
type Bugs struct {
	// PromoteIgnoresLSN picks the failover candidate by name instead of by
	// how much WAL it has. Loses acknowledged writes when the lowest-named
	// replica is the one that lags.
	PromoteIgnoresLSN bool
	// SkipFencing never kills the old primary's Postgres when its lease
	// runs out or its Postgres stops answering. Gives two primaries.
	SkipFencing bool
	// NoReplicaFence lets replicas keep streaming from the old primary
	// while the new one is elected, so the old primary can keep getting
	// synchronous acks from them.
	NoReplicaFence bool
	// LeaseFromRecvTime measures the lease from when the keepalive response
	// arrived rather than when the request was sent, so the agent believes
	// its lease lasts longer than etcd does when the etcd link is slow.
	LeaseFromRecvTime bool
}

var bugNames = map[string]func(*Bugs){
	"promote-ignores-lsn":  func(b *Bugs) { b.PromoteIgnoresLSN = true },
	"skip-fencing":         func(b *Bugs) { b.SkipFencing = true },
	"no-replica-fence":     func(b *Bugs) { b.NoReplicaFence = true },
	"lease-from-recv-time": func(b *Bugs) { b.LeaseFromRecvTime = true },
}

// BugNames lists the switchable bugs, for help text and the harness.
func BugNames() []string {
	return []string{"promote-ignores-lsn", "skip-fencing", "no-replica-fence", "lease-from-recv-time"}
}

// ParseBugs turns "a,b" into Bugs. It refuses unless PGFO_ALLOW_BUGS=1.
func ParseBugs(s string) (Bugs, error) {
	var b Bugs
	if strings.TrimSpace(s) == "" {
		return b, nil
	}
	if os.Getenv("PGFO_ALLOW_BUGS") != "1" {
		return b, fmt.Errorf("--bugs needs PGFO_ALLOW_BUGS=1 (test-only)")
	}
	for _, n := range strings.Split(s, ",") {
		f, ok := bugNames[strings.TrimSpace(n)]
		if !ok {
			return b, fmt.Errorf("unknown bug %q (have %v)", n, BugNames())
		}
		f(&b)
	}
	return b, nil
}

func (b Bugs) String() string {
	var out []string
	if b.PromoteIgnoresLSN {
		out = append(out, "promote-ignores-lsn")
	}
	if b.SkipFencing {
		out = append(out, "skip-fencing")
	}
	if b.NoReplicaFence {
		out = append(out, "no-replica-fence")
	}
	if b.LeaseFromRecvTime {
		out = append(out, "lease-from-recv-time")
	}
	return strings.Join(out, ",")
}
