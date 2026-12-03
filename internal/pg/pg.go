//go:build linux

// Package pg drives one PostgreSQL instance through its own binaries
// (initdb, pg_ctl, pg_basebackup, pg_rewind, pg_controldata) and finds its
// processes in /proc so they can be killed or frozen.
package pg

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Instance is one Postgres data directory and how to run it.
type Instance struct {
	Title   string // cluster_name; process titles are "postgres: <Title>: ..."
	BinDir  string
	LibDir  string // prepended to LD_LIBRARY_PATH (relocated binaries)
	DataDir string
	SockDir string
	LogFile string
	Port    int
}

func (i *Instance) env() []string {
	env := os.Environ()
	if i.LibDir != "" {
		env = append(env, "LD_LIBRARY_PATH="+i.LibDir+":"+os.Getenv("LD_LIBRARY_PATH"))
	}
	return append(env, "PGCONNECT_TIMEOUT=3")
}

func (i *Instance) run(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, filepath.Join(i.BinDir, name), args...)
	cmd.Env = i.env()
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	if err != nil {
		return out.String(), fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(lastLines(out.String(), 4)))
	}
	return out.String(), nil
}

func lastLines(s string, n int) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	if len(l) > n {
		l = l[len(l)-n:]
	}
	return strings.Join(l, " | ")
}

// HasData reports whether the data directory holds a cluster.
func (i *Instance) HasData() bool {
	_, err := os.Stat(filepath.Join(i.DataDir, "PG_VERSION"))
	return err == nil
}

// baseConf is appended to postgresql.conf after initdb. Node-specific
// settings (port, socket dir, cluster_name) go on the command line instead,
// because pg_basebackup and pg_rewind copy postgresql.conf between nodes.
const baseConf = `
# --- pg-failover ---
listen_addresses = '127.0.0.1'
max_connections = 60
shared_buffers = 16MB
wal_level = replica
max_wal_senders = 10
wal_keep_size = 256MB
max_wal_size = 256MB
min_wal_size = 64MB
hot_standby = on
hot_standby_feedback = on
wal_log_hints = on                 # pg_rewind needs this (or data checksums)
synchronous_commit = on
wal_receiver_timeout = 5s
wal_sender_timeout = 5s
wal_retrieve_retry_interval = 500ms
jit = off                          # the relocated binaries ship without libLLVM
log_line_prefix = '%m [%p] '
log_min_messages = warning
log_connections = off
include_if_exists = 'pgfo.conf'    # rewritten by the agent: primary_conninfo, synchronous_standby_names
`

// Initdb creates a new cluster (trust auth on 127.0.0.1 only: see README Limits).
func (i *Instance) Initdb(ctx context.Context) error {
	if _, err := i.run(ctx, "initdb", "-D", i.DataDir, "-U", "postgres", "-A", "trust", "--no-sync", "-E", "UTF8"); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(i.DataDir, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(baseConf)
	return err
}

// Dynamic is the part of the configuration the agent rewrites.
type Dynamic struct {
	PrimaryHost string // "" = stream from nobody
	PrimaryPort int
	AppName     string
	SyncNames   string // synchronous_standby_names; "" = async
}

// WriteDynamic rewrites pgfo.conf. Takes effect on Reload or Start.
func (i *Instance) WriteDynamic(d Dynamic) error {
	conninfo := ""
	if d.PrimaryHost != "" {
		conninfo = fmt.Sprintf("host=%s port=%d user=postgres application_name=%s connect_timeout=2 keepalives_idle=2 keepalives_interval=1 keepalives_count=2",
			d.PrimaryHost, d.PrimaryPort, d.AppName)
	}
	body := fmt.Sprintf("# written by pgfo agent\nprimary_conninfo = '%s'\nsynchronous_standby_names = '%s'\n", conninfo, d.SyncNames)
	tmp := filepath.Join(i.DataDir, "pgfo.conf.tmp")
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(i.DataDir, "pgfo.conf"))
}

// SetStandby creates or removes standby.signal.
func (i *Instance) SetStandby(on bool) error {
	p := filepath.Join(i.DataDir, "standby.signal")
	if on {
		return os.WriteFile(p, nil, 0o600)
	}
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (i *Instance) IsStandbyConfigured() bool {
	_, err := os.Stat(filepath.Join(i.DataDir, "standby.signal"))
	return err == nil
}

// Start runs pg_ctl start and waits until it accepts connections.
func (i *Instance) Start(ctx context.Context) error {
	opts := fmt.Sprintf("-p %d -k %s -c cluster_name=%s", i.Port, i.SockDir, i.Title)
	_, err := i.run(ctx, "pg_ctl", "-D", i.DataDir, "-l", i.LogFile, "-w", "-t", "60", "-o", opts, "start")
	return err
}

// Stop runs pg_ctl stop with mode fast or immediate.
func (i *Instance) Stop(ctx context.Context, mode string) error {
	_, err := i.run(ctx, "pg_ctl", "-D", i.DataDir, "-m", mode, "-w", "-t", "30", "stop")
	return err
}

func (i *Instance) Reload(ctx context.Context) error {
	_, err := i.run(ctx, "pg_ctl", "-D", i.DataDir, "reload")
	return err
}

// Promote asks the server to end recovery and returns at once (pg_ctl -W).
// It does not wait for the promotion to finish: the agent's main loop is
// also what renews the leader lease, so it must not block for as long as a
// promotion can take (replaying the received WAL, writing the end-of-recovery
// record and the new timeline's history file). The agent watches
// pg_is_in_recovery() to see when the promotion is done.
func (i *Instance) Promote(ctx context.Context) error {
	_, err := i.run(ctx, "pg_ctl", "-D", i.DataDir, "-W", "promote")
	return err
}

// BaseBackup clones a new standby from a running server.
func (i *Instance) BaseBackup(ctx context.Context, host string, port int) error {
	if err := os.RemoveAll(i.DataDir); err != nil {
		return err
	}
	_, err := i.run(ctx, "pg_basebackup", "-h", host, "-p", strconv.Itoa(port), "-U", "postgres",
		"-D", i.DataDir, "-X", "stream", "-c", "fast", "--no-password")
	return err
}

// Rewind makes a stopped former primary (or diverged standby) consistent
// with the source server, so it can follow it. Removes standby.signal
// first: pg_rewind may run single-user crash recovery, which refuses
// standby mode.
func (i *Instance) Rewind(ctx context.Context, host string, port int) (string, error) {
	_ = i.SetStandby(false)
	_ = os.Remove(filepath.Join(i.DataDir, "recovery.signal"))
	src := fmt.Sprintf("host=%s port=%d user=postgres dbname=postgres connect_timeout=3", host, port)
	return i.run(ctx, "pg_rewind", "-D", i.DataDir, "--source-server="+src)
}

// ControlData parses pg_controldata output.
func (i *Instance) ControlData(ctx context.Context) (map[string]string, error) {
	out, err := i.run(ctx, "pg_controldata", "-D", i.DataDir)
	if err != nil {
		return nil, err
	}
	m := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m, nil
}

// ParseLSN turns "16/B374D848" into a byte position.
func ParseLSN(s string) (uint64, error) {
	hi, lo, ok := strings.Cut(strings.TrimSpace(s), "/")
	if !ok {
		return 0, fmt.Errorf("bad lsn %q", s)
	}
	h, err := strconv.ParseUint(hi, 16, 32)
	if err != nil {
		return 0, err
	}
	l, err := strconv.ParseUint(lo, 16, 32)
	if err != nil {
		return 0, err
	}
	return h<<32 | l, nil
}

// ForkPoint parses a timeline .history file and returns the LSN at which
// the newest timeline branched off (the last entry's switch point).
func ForkPoint(history string) uint64 {
	var fork uint64
	for _, line := range strings.Split(history, "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 && !strings.HasPrefix(f[0], "#") {
			if v, err := ParseLSN(f[1]); err == nil {
				fork = v
			}
		}
	}
	return fork
}

func FormatLSN(v uint64) string { return fmt.Sprintf("%X/%X", v>>32, v&0xffffffff) }

// PostmasterPID returns the pid in postmaster.pid if that process is alive
// and is a postgres for this data directory.
func (i *Instance) PostmasterPID() int {
	b, err := os.ReadFile(filepath.Join(i.DataDir, "postmaster.pid"))
	if err != nil {
		return 0
	}
	line, _, _ := strings.Cut(string(b), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || pid <= 0 {
		return 0
	}
	cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil || !bytes.Contains(cmd, []byte(i.DataDir)) {
		return 0
	}
	return pid
}

// Procs returns the postmaster (first, if alive) and every process whose
// title says it belongs to this instance, including orphans whose
// postmaster is already dead.
func (i *Instance) Procs() []int {
	var pids []int
	pm := i.PostmasterPID()
	if pm > 0 {
		pids = append(pids, pm)
	}
	prefix := []byte("postgres: " + i.Title + ": ")
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == pm {
			continue
		}
		cmd, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if err == nil && bytes.HasPrefix(cmd, prefix) {
			pids = append(pids, pid)
		}
	}
	return pids
}

// Signal sends sig to every process of the instance (postmaster first).
func (i *Instance) Signal(sig syscall.Signal) int {
	n := 0
	for _, pid := range i.Procs() {
		if syscall.Kill(pid, sig) == nil {
			n++
		}
	}
	return n
}

// Kill is the fence: SIGKILL every process of the instance, postmaster
// first so it cannot fork new backends, and repeat until none is left.
// SIGKILL also works on a process frozen with SIGSTOP. It does no I/O
// beyond reading /proc, so it cannot hang on a sick server.
func (i *Instance) Kill() (int, error) {
	total := 0
	deadline := time.Now().Add(3 * time.Second)
	for {
		pids := i.Procs()
		if len(pids) == 0 {
			return total, nil
		}
		for _, pid := range pids {
			if syscall.Kill(pid, syscall.SIGKILL) == nil {
				total++
			}
		}
		if time.Now().After(deadline) {
			return total, fmt.Errorf("processes still alive after SIGKILL: %v", pids)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Running reports whether the postmaster is alive.
func (i *Instance) Running() bool { return i.PostmasterPID() > 0 }
