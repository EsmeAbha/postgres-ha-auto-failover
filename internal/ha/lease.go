package ha

import (
	"fmt"
	"time"
)

// Role is the agent's view of what its local Postgres is allowed to be.
type Role int

const (
	// Follower: not the leader. Postgres must be a standby (or stopped).
	Follower Role = iota
	// Leader: holds the leader key and a lease it believes is still valid.
	// Only in this state may the local Postgres accept writes.
	Leader
	// Fenced: was the leader, and the lease ran out (or Postgres stopped
	// answering). The local Postgres has been killed. The agent must release
	// the leader key and rejoin as a standby before it can lead again.
	Fenced
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Leader:
		return "leader"
	case Fenced:
		return "fenced"
	}
	return fmt.Sprintf("role(%d)", int(r))
}

// Lease tracks, by the agent's own monotonic clock, the latest moment at
// which the agent can be sure etcd has not yet expired its lease.
//
// The argument: a keepalive request sent at local time s reaches etcd at some
// time r >= s, and etcd then sets the lease to expire at r + TTL. So etcd
// cannot expire the lease before s + TTL, measured on a clock that runs at
// the same rate as ours. Margin covers clock-rate drift between the hosts and
// the time it takes to kill Postgres. The agent kills its Postgres at
// s + TTL - Margin, which is before etcd can hand the leader key to anyone.
//
// Measuring from the response's arrival instead (the LeaseFromRecvTime bug)
// is the classic mistake: with a slow link the agent thinks it has up to one
// round trip more than it really has.
type Lease struct {
	TTL    time.Duration
	Margin time.Duration
	Bugs   Bugs

	role       Role
	validUntil time.Time
	fences     int
}

func NewLease(ttl, margin time.Duration, bugs Bugs) *Lease {
	if margin >= ttl {
		panic("lease margin must be smaller than the TTL")
	}
	return &Lease{TTL: ttl, Margin: margin, Bugs: bugs}
}

// KeepAliveOK records that a keepalive sent at sentAt succeeded and its
// response arrived at recvAt; etcd reported ttl seconds remaining.
func (l *Lease) KeepAliveOK(sentAt, recvAt time.Time, ttl time.Duration) {
	base := sentAt
	if l.Bugs.LeaseFromRecvTime {
		base = recvAt
	}
	v := base.Add(ttl - l.Margin)
	if v.After(l.validUntil) {
		l.validUntil = v
	}
}

// Granted records a fresh lease grant, sent at sentAt.
func (l *Lease) Granted(sentAt time.Time, ttl time.Duration) {
	l.validUntil = sentAt.Add(ttl - l.Margin)
}

// Valid reports whether the lease is certainly still held at now.
func (l *Lease) Valid(now time.Time) bool { return now.Before(l.validUntil) }

// Remaining is how long the lease is certainly held; <= 0 means not held.
func (l *Lease) Remaining(now time.Time) time.Duration { return l.validUntil.Sub(now) }

func (l *Lease) Role() Role            { return l.role }
func (l *Lease) Fences() int           { return l.fences }
func (l *Lease) ValidUntil() time.Time { return l.validUntil }

// BecomeLeader is called after the leader key was written with this lease.
// It refuses if the lease may already have expired: then the key we just
// wrote may already be gone and someone else may hold it.
func (l *Lease) BecomeLeader(now time.Time) error {
	if l.role == Fenced {
		return fmt.Errorf("fenced: release and rejoin first")
	}
	if !l.Valid(now) {
		return fmt.Errorf("lease not certainly valid (remaining %v)", l.Remaining(now))
	}
	l.role = Leader
	return nil
}

// Action is what Check tells the agent to do.
type Action int

const (
	None Action = iota
	// Fence: kill the local Postgres now, before doing anything else.
	Fence
)

// Check is called often (every 50 ms by the agent's fencer goroutine,
// independent of the main loop, so a main loop blocked on etcd cannot delay
// it). A leader whose lease is no longer certainly valid must fence.
func (l *Lease) Check(now time.Time) Action {
	if l.role != Leader || l.Valid(now) {
		return None
	}
	return l.lose()
}

// StepDown is used when the leader gives up for another reason: its
// Postgres stopped answering, or it saw another node holding the leader key.
func (l *Lease) StepDown() Action {
	if l.role != Leader {
		return None
	}
	return l.lose()
}

func (l *Lease) lose() Action {
	if l.Bugs.SkipFencing {
		// The bug: stop acting as leader but leave Postgres running.
		l.role = Follower
		return None
	}
	l.role = Fenced
	l.fences++
	return Fence
}

// Released is called once the fenced agent has deleted its leader key (or
// seen someone else hold it), revoked its old lease and started a new one.
// Only then may it follow a new leader and later lead again.
func (l *Lease) Released() {
	if l.role == Fenced {
		l.role = Follower
	}
}

// Demoted is used for a planned switchover: Postgres was stopped cleanly
// before the leader key was released, so no fence is needed.
func (l *Lease) Demoted() {
	if l.role == Leader {
		l.role = Follower
	}
}
