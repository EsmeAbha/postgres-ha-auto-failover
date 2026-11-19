//go:build linux

package agent

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"
)

// Duration is a time.Duration that reads "5s" from JSON.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	*d = Duration(v)
	return err
}
func (d Duration) D() time.Duration { return time.Duration(d) }

// Config is one agent's configuration (one per Postgres node).
type Config struct {
	Name    string            `json:"name"`
	Cluster string            `json:"cluster"`
	Nodes   []string          `json:"nodes"` // every node in the cluster, including this one
	Peers   map[string]string `json:"peers"` // node -> host:port of its Postgres, as reachable from this node
	PGBin   string            `json:"pg_bin"`
	PGLib   string            `json:"pg_lib"`
	DataDir string            `json:"data_dir"`
	SockDir string            `json:"sock_dir"`
	PGLog   string            `json:"pg_log"`
	Port    int               `json:"port"` // local Postgres port
	API     string            `json:"api"`  // status/metrics listen address
	Etcd    []string          `json:"etcd"`

	TTL           Duration `json:"ttl"`            // leader lease TTL
	Margin        Duration `json:"margin"`         // fence this long before the lease could expire
	Tick          Duration `json:"tick"`           // main loop period
	FailThreshold int      `json:"fail_threshold"` // failed probes before the primary is declared down
	RejoinWait    Duration `json:"rejoin_wait"`    // a fenced node stays down this long waiting for a new leader
	Sync          bool     `json:"sync"`           // synchronous_standby_names = 'ANY 1 (others)'
	Bugs          string   `json:"bugs,omitempty"`
}

func (c *Config) Defaults() {
	if c.TTL == 0 {
		c.TTL = Duration(5 * time.Second)
	}
	if c.Margin == 0 {
		c.Margin = Duration(time.Second)
	}
	if c.Tick == 0 {
		c.Tick = Duration(500 * time.Millisecond)
	}
	if c.FailThreshold == 0 {
		c.FailThreshold = 2
	}
	if c.RejoinWait == 0 {
		c.RejoinWait = Duration(10 * time.Second)
	}
}

func LoadConfig(path string) (Config, error) {
	var c Config
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	c.Defaults()
	if c.Name == "" || len(c.Nodes) < 2 || len(c.Etcd) == 0 {
		return c, fmt.Errorf("config: name, nodes and etcd are required")
	}
	if c.TTL.D()%time.Second != 0 {
		return c, fmt.Errorf("config: ttl must be whole seconds (etcd leases are)")
	}
	return c, nil
}

func (c *Config) peer(node string) (string, int, error) {
	hp, ok := c.Peers[node]
	if !ok {
		return "", 0, fmt.Errorf("no peer address for %s", node)
	}
	h, p, err := net.SplitHostPort(hp)
	if err != nil {
		return "", 0, err
	}
	port, err := strconv.Atoi(p)
	return h, port, err
}
