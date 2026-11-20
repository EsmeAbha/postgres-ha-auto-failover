// Package dcs is the agents' view of etcd: the leader key, member status,
// failover history, pause and switchover requests. Every key lives under
// /pgfo/<cluster>/.
package dcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/ha"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
)

// Status is what an agent publishes about its node, attached to its lease.
type Status struct {
	ha.Member
	Role      string            `json:"role"` // primary | standby | stopped | fenced | bootstrapping
	API       string            `json:"api"`
	LeaseLeft float64           `json:"lease_left_s"`
	Lag       map[string]int64  `json:"lag_bytes,omitempty"` // primary only: standby -> bytes behind (flush)
	SyncState map[string]string `json:"sync_state,omitempty"`
	Error     string            `json:"error,omitempty"`
	Updated   time.Time         `json:"updated"`
}

// History records failovers and switchovers.
type History struct {
	Count    int       `json:"count"`
	Last     time.Time `json:"last"`
	LastFrom string    `json:"last_from"`
	LastTo   string    `json:"last_to"`
	LastKind string    `json:"last_kind"`
}

// Switchover is a planned-switchover request from the CLI.
type Switchover struct {
	To          string    `json:"to,omitempty"`
	RequestedAt time.Time `json:"requested_at"`
}

// Snapshot is one consistent read of the whole cluster prefix.
type Snapshot struct {
	Leader      string
	LeaderLease clientv3.LeaseID
	Members     map[string]Status
	History     History
	HistoryRev  int64
	Paused      bool
	Switchover  *Switchover
	Handover    *ha.Handover
	InitBy      string
	Revision    int64
}

type Client struct {
	Cli     *clientv3.Client
	prefix  string
	Timeout time.Duration
}

// New connects to etcd. Reconnect backoff is capped at 1 s: the gRPC
// default grows to 120 s, which after a healed partition would keep an
// agent away from etcd far longer than any lease TTL.
func New(endpoints []string, cluster string) (*Client, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:            endpoints,
		DialTimeout:          2 * time.Second,
		DialKeepAliveTime:    2 * time.Second,
		DialKeepAliveTimeout: time.Second,
		Logger:               zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		})},
	})
	if err != nil {
		return nil, err
	}
	return &Client{Cli: cli, prefix: "/pgfo/" + cluster + "/", Timeout: time.Second}, nil
}

func (c *Client) Close() error { return c.Cli.Close() }

func (c *Client) key(k string) string { return c.prefix + k }

func (c *Client) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), c.Timeout)
}

func (c *Client) Grant(ttl time.Duration) (clientv3.LeaseID, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	r, err := c.Cli.Grant(ctx, int64(ttl/time.Second))
	if err != nil {
		return 0, err
	}
	return r.ID, nil
}

// ErrLeaseGone means etcd no longer has the lease: it has expired.
var ErrLeaseGone = errors.New("lease not found")

// KeepAlive renews the lease once and returns the TTL etcd granted. The
// timeout can be longer than for other calls: the caller measures the
// lease from when the request was sent, so even a slow answer is safe to use.
func (c *Client) KeepAlive(id clientv3.LeaseID, timeout time.Duration) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	r, err := c.Cli.KeepAliveOnce(ctx, id)
	if err != nil {
		if strings.Contains(err.Error(), "requested lease not found") {
			return 0, ErrLeaseGone
		}
		return 0, err
	}
	if r.TTL <= 0 {
		return 0, ErrLeaseGone
	}
	return time.Duration(r.TTL) * time.Second, nil
}

func (c *Client) Revoke(id clientv3.LeaseID) error {
	ctx, cancel := c.ctx()
	defer cancel()
	_, err := c.Cli.Revoke(ctx, id)
	return err
}

func (c *Client) Snapshot() (*Snapshot, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	r, err := c.Cli.Get(ctx, c.prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	s := &Snapshot{Members: map[string]Status{}, Revision: r.Header.Revision}
	for _, kv := range r.Kvs {
		k := strings.TrimPrefix(string(kv.Key), c.prefix)
		switch {
		case k == "leader":
			s.Leader, s.LeaderLease = string(kv.Value), clientv3.LeaseID(kv.Lease)
		case strings.HasPrefix(k, "members/"):
			var st Status
			if json.Unmarshal(kv.Value, &st) == nil {
				s.Members[strings.TrimPrefix(k, "members/")] = st
			}
		case k == "history":
			_ = json.Unmarshal(kv.Value, &s.History)
			s.HistoryRev = kv.ModRevision
		case k == "pause":
			s.Paused = true
		case k == "switchover":
			var sw Switchover
			if json.Unmarshal(kv.Value, &sw) == nil {
				s.Switchover = &sw
			}
		case k == "handover":
			var h ha.Handover
			if json.Unmarshal(kv.Value, &h) == nil {
				s.Handover = &h
			}
		case k == "initialize":
			s.InitBy = string(kv.Value)
		}
	}
	return s, nil
}

func (c *Client) PutMember(name string, st Status, lease clientv3.LeaseID) error {
	b, _ := json.Marshal(st)
	ctx, cancel := c.ctx()
	defer cancel()
	_, err := c.Cli.Put(ctx, c.key("members/"+name), string(b), clientv3.WithLease(lease))
	return err
}

// AcquireLeader writes the leader key only if nobody holds it. Atomic.
func (c *Client) AcquireLeader(name string, lease clientv3.LeaseID) (bool, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	k := c.key("leader")
	r, err := c.Cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(k), "=", 0)).
		Then(clientv3.OpPut(k, name, clientv3.WithLease(lease))).
		Commit()
	if err != nil {
		return false, err
	}
	return r.Succeeded, nil
}

// ReleaseLeader deletes the leader key if it still names us.
func (c *Client) ReleaseLeader(name string) error {
	ctx, cancel := c.ctx()
	defer cancel()
	k := c.key("leader")
	_, err := c.Cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(k), "=", name)).Then(clientv3.OpDelete(k)).Commit()
	return err
}

// TryInit claims the right to initdb the cluster. Permanent key.
func (c *Client) TryInit(name string) (bool, error) {
	ctx, cancel := c.ctx()
	defer cancel()
	k := c.key("initialize")
	r, err := c.Cli.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(k), "=", 0)).Then(clientv3.OpPut(k, name)).Commit()
	if err != nil {
		return false, err
	}
	return r.Succeeded, nil
}

// RecordFailover increments the failover counter with compare-and-swap.
func (c *Client) RecordFailover(from, to, kind string) error {
	for attempt := 0; attempt < 5; attempt++ {
		s, err := c.Snapshot()
		if err != nil {
			return err
		}
		h := s.History
		h.Count++
		h.Last, h.LastFrom, h.LastTo, h.LastKind = time.Now(), from, to, kind
		b, _ := json.Marshal(h)
		k := c.key("history")
		ctx, cancel := c.ctx()
		r, err := c.Cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(k), "=", s.HistoryRev)).Then(clientv3.OpPut(k, string(b))).Commit()
		cancel()
		if err != nil {
			return err
		}
		if r.Succeeded {
			return nil
		}
	}
	return fmt.Errorf("history: too much contention")
}

// Handover atomically, if we are still leader: writes the handover record
// (on its own short lease so a dead target cannot block elections forever),
// deletes the switchover request and releases the leader key.
func (c *Client) Handover(from string, h ha.Handover, ttl time.Duration) error {
	lease, err := c.Grant(ttl)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(h)
	ctx, cancel := c.ctx()
	defer cancel()
	k := c.key("leader")
	r, err := c.Cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(k), "=", from)).
		Then(clientv3.OpPut(c.key("handover"), string(b), clientv3.WithLease(lease)),
			clientv3.OpDelete(c.key("switchover")),
			clientv3.OpDelete(k)).Commit()
	if err != nil {
		return err
	}
	if !r.Succeeded {
		return fmt.Errorf("no longer leader")
	}
	return nil
}

func (c *Client) DeleteHandover() error {
	ctx, cancel := c.ctx()
	defer cancel()
	_, err := c.Cli.Delete(ctx, c.key("handover"))
	return err
}

func (c *Client) SetPause(on bool) error {
	ctx, cancel := c.ctx()
	defer cancel()
	var err error
	if on {
		_, err = c.Cli.Put(ctx, c.key("pause"), time.Now().Format(time.RFC3339))
	} else {
		_, err = c.Cli.Delete(ctx, c.key("pause"))
	}
	return err
}

// RequestSwitchover writes a request that expires after ttl.
func (c *Client) RequestSwitchover(to string, ttl time.Duration) error {
	lease, err := c.Grant(ttl)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(Switchover{To: to, RequestedAt: time.Now()})
	ctx, cancel := c.ctx()
	defer cancel()
	_, err = c.Cli.Put(ctx, c.key("switchover"), string(b), clientv3.WithLease(lease))
	return err
}

func (c *Client) DeleteSwitchover() error {
	ctx, cancel := c.ctx()
	defer cancel()
	_, err := c.Cli.Delete(ctx, c.key("switchover"))
	return err
}
