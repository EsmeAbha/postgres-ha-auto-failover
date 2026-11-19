package netfault

import (
	"bufio"
	"net"
	"testing"
	"time"
)

func echoServer(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					c.Write([]byte(line))
				}
			}()
		}
	}()
	return ln.Addr().String()
}

func freePort(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := ln.Addr().String()
	ln.Close()
	return a
}

func roundTrip(t *testing.T, c net.Conn, r *bufio.Reader, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	c.SetDeadline(time.Now().Add(timeout))
	if _, err := c.Write([]byte("ping\n")); err != nil {
		return 0, err
	}
	_, err := r.ReadString('\n')
	return time.Since(start), err
}

func TestLinkBlackholeHoldsThenDelivers(t *testing.T) {
	l := &Link{Name: "t", Listen: freePort(t), Target: echoServer(t)}
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	c, err := net.Dial("tcp", l.Listen)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := bufio.NewReader(c)
	if _, err := roundTrip(t, c, r, time.Second); err != nil {
		t.Fatalf("pass-through: %v", err)
	}
	l.SetBlackhole(true)
	if _, err := roundTrip(t, c, r, 300*time.Millisecond); err == nil {
		t.Fatal("bytes crossed a blackholed link")
	}
	l.SetBlackhole(false)
	// The ping sent during the partition is delivered after it heals.
	c.SetDeadline(time.Now().Add(time.Second))
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatalf("held bytes not delivered after heal: %v", err)
	}
}

func TestLinkDelay(t *testing.T) {
	l := &Link{Name: "t", Listen: freePort(t), Target: echoServer(t)}
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetDelay(100*time.Millisecond, 50*time.Millisecond)
	c, err := net.Dial("tcp", l.Listen)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	rtt, err := roundTrip(t, c, bufio.NewReader(c), 2*time.Second)
	if err != nil || rtt < 150*time.Millisecond || rtt > 600*time.Millisecond {
		t.Fatalf("rtt %v err %v, want ~150ms", rtt, err)
	}
}

func TestLinkRateCap(t *testing.T) {
	l := &Link{Name: "t", Listen: freePort(t), Target: echoServer(t)}
	if err := l.Start(); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	l.SetRate(64<<10, 0) // 64 KiB/s on the way back
	c, err := net.Dial("tcp", l.Listen)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	line := make([]byte, 32<<10)
	for i := range line {
		line[i] = 'x'
	}
	line[len(line)-1] = '\n'
	start := time.Now()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	c.Write(line)
	if _, err := bufio.NewReader(c).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("32 KiB at 64 KiB/s took %v", d)
	}
}
