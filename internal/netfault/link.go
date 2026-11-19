// Package netfault is a fault-injecting TCP proxy. Every connection between
// nodes in the test cluster goes through one Link per (source, destination),
// so the harness can partition a node, add latency, or cap bandwidth without
// root, iptables or tc.
//
// A partition is a blackhole, not a reset: bytes stop moving in both
// directions but sockets stay open, as on a real network where packets are
// dropped. Bytes held during the partition are delivered after it heals,
// like TCP retransmission would (if the endpoints have not timed out first).
package netfault

import (
	"net"
	"sync"
	"time"
)

// Link forwards Listen -> Target.
type Link struct {
	Name   string
	Listen string
	Target string

	mu   sync.Mutex
	cond *sync.Cond
	// blackholeUp/Down hold bytes in one direction; a full partition sets both.
	blackholeUp, blackholeDown bool
	// Down applies to bytes flowing Target -> client (for a replica's link
	// to the primary, that is the WAL stream); Up to client -> Target.
	downDelay, upDelay time.Duration
	downRate, upRate   int // bytes per second, 0 = unlimited
	ln                 net.Listener
	conns              map[net.Conn]struct{}
	closed             bool
}

func (l *Link) Start() error {
	ln, err := net.Listen("tcp", l.Listen)
	if err != nil {
		return err
	}
	l.ln = ln
	l.cond = sync.NewCond(&l.mu)
	l.conns = map[net.Conn]struct{}{}
	go l.accept()
	return nil
}

func (l *Link) accept() {
	for {
		c, err := l.ln.Accept()
		if err != nil {
			return
		}
		go l.serve(c)
	}
}

func (l *Link) track(c net.Conn, add bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if add {
		if l.closed {
			return false
		}
		l.conns[c] = struct{}{}
	} else {
		delete(l.conns, c)
	}
	return true
}

func (l *Link) serve(c net.Conn) {
	if !l.track(c, true) {
		c.Close()
		return
	}
	defer l.track(c, false)
	defer c.Close()
	// A connection opened during a partition hangs, like a SYN that is
	// never answered, until the partition heals.
	if !l.waitOpen(false) {
		return
	}
	s, err := net.DialTimeout("tcp", l.Target, 2*time.Second)
	if err != nil {
		return
	}
	if !l.track(s, true) {
		s.Close()
		return
	}
	defer l.track(s, false)
	defer s.Close()
	if tc, ok := s.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(64 << 10) // bound what sits in kernel buffers when a rate cap is on
	}
	done := make(chan struct{}, 2)
	go func() { l.pipe(s, c, false); done <- struct{}{} }()
	go func() { l.pipe(c, s, true); done <- struct{}{} }()
	<-done
	c.Close()
	s.Close()
	<-done
}

// waitOpen blocks while the direction is blackholed. False if the link closed.
func (l *Link) waitOpen(down bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for !l.closed && ((down && l.blackholeDown) || (!down && l.blackholeUp)) {
		l.cond.Wait()
	}
	return !l.closed
}

func (l *Link) params(down bool) (time.Duration, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if down {
		return l.downDelay, l.downRate
	}
	return l.upDelay, l.upRate
}

type chunk struct {
	b  []byte
	at time.Time
}

// pipe copies src -> dst through a bounded delay line. A reader goroutine
// timestamps chunks; the writer releases each one after the delay, waits
// out any blackhole, and paces itself to the rate cap.
func (l *Link) pipe(dst, src net.Conn, down bool) {
	q := make(chan chunk, 64) // at most 64 x 16 KiB in flight per direction
	go func() {
		defer close(q)
		for {
			buf := make([]byte, 16<<10)
			n, err := src.Read(buf)
			if n > 0 {
				q <- chunk{b: buf[:n], at: time.Now()}
			}
			if err != nil {
				return
			}
		}
	}()
	for ch := range q {
		delay, _ := l.params(down)
		if wait := time.Until(ch.at.Add(delay)); wait > 0 {
			time.Sleep(wait)
		}
		if !l.waitOpen(down) {
			return
		}
		for len(ch.b) > 0 {
			n := len(ch.b)
			_, rate := l.params(down)
			if rate > 0 && n > 4096 {
				n = 4096
			}
			if _, err := dst.Write(ch.b[:n]); err != nil {
				drain(q)
				return
			}
			ch.b = ch.b[n:]
			if rate > 0 {
				time.Sleep(time.Duration(float64(n) / float64(rate) * float64(time.Second)))
			}
		}
	}
	if tc, ok := dst.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	}
}

func drain(q chan chunk) {
	go func() {
		for range q {
		}
	}()
}

// SetBlackhole starts or heals a full partition on this link.
func (l *Link) SetBlackhole(on bool) { l.SetBlackholeDir(on, on) }

// SetBlackholeDir blackholes each direction separately (an asymmetric
// partition: e.g. requests are lost but responses still arrive).
func (l *Link) SetBlackholeDir(up, down bool) {
	l.mu.Lock()
	l.blackholeUp, l.blackholeDown = up, down
	l.mu.Unlock()
	l.cond.Broadcast()
}

// SetDelay sets one-way latency for each direction.
func (l *Link) SetDelay(down, up time.Duration) {
	l.mu.Lock()
	l.downDelay, l.upDelay = down, up
	l.mu.Unlock()
}

// SetRate caps bandwidth in bytes/second for each direction (0 = no cap).
func (l *Link) SetRate(down, up int) {
	l.mu.Lock()
	l.downRate, l.upRate = down, up
	l.mu.Unlock()
}

// Reset clears every fault.
func (l *Link) Reset() {
	l.SetDelay(0, 0)
	l.SetRate(0, 0)
	l.SetBlackhole(false)
}

// DropAll closes every connection through the link (used between test
// iterations, never as a fault: a fault keeps connections open).
func (l *Link) DropAll() {
	l.mu.Lock()
	for c := range l.conns {
		c.Close()
	}
	l.mu.Unlock()
}

func (l *Link) Close() {
	l.mu.Lock()
	l.closed = true
	for c := range l.conns {
		c.Close()
	}
	l.mu.Unlock()
	l.cond.Broadcast()
	if l.ln != nil {
		l.ln.Close()
	}
}
