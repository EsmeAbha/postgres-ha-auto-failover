//go:build linux

package chaos

import (
	"bufio"
	"encoding/json"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/cluster"
)

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) { w.t.Log(string(p)); return len(p), nil }

// TestSlowPromotionIsNotFenced is the regression test for the double
// promotions in the chaos matrix. A promotion that takes longer than lease
// TTL - margin used to block the agent's main loop, which is also what
// renews the lease, so the fencer killed the new primary and the cluster had
// to elect again (with a 5 s promotion: again and again, never converging).
// Here every promotion takes 5 s (TTL 5 s, margin 1 s) and each kill -9 of
// the primary must give exactly one promotion and lose nothing.
//
// It runs a real cluster, so it needs PostgreSQL 16 and etcd binaries:
// PGFO_PG_BIN, PGFO_ETCD (and PGFO_PG_LIB for relocated binaries). Without
// them it is skipped. CI runs it in the chaos-short job.
func TestSlowPromotionIsNotFenced(t *testing.T) {
	pgBin, etcd := os.Getenv("PGFO_PG_BIN"), os.Getenv("PGFO_ETCD")
	if pgBin == "" || etcd == "" {
		t.Skip("needs PGFO_PG_BIN and PGFO_ETCD: real PostgreSQL 16 and etcd binaries")
	}
	dir := t.TempDir()
	self := filepath.Join(dir, "pgfo")
	build := exec.Command("go", "build", "-o", self, "github.com/EsmeAbha/postgres-ha-auto-failover/cmd/pgfo")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build pgfo: %v\n%s", err, out)
	}
	l := log.New(testWriter{t}, "", log.Ltime)
	out := filepath.Join(dir, "results.jsonl")
	const runs = 3
	err := Run(Options{
		Cluster: cluster.Options{RunDir: filepath.Join(dir, "run"), Base: 17000, Name: "slowpromote", Sync: true,
			PGBin: pgBin, PGLib: os.Getenv("PGFO_PG_LIB"), EtcdBin: etcd, Self: self, Log: l},
		Scenario: "slow-promote", Runs: runs, Out: out, Log: l,
	})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got []Result
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r Result
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if len(got) != runs {
		t.Fatalf("%d of %d iterations recorded (the harness stops after one that does not converge)", len(got), runs)
	}
	for _, r := range got {
		if !r.Converged || r.Failovers != 1 || r.Lost+r.LostProbe != 0 || r.DualPrimary != 0 {
			t.Errorf("#%d: converged=%v promotions=%d lost=%d split-brain=%d rto=%.0fms %s",
				r.Iter, r.Converged, r.Failovers, r.Lost+r.LostProbe, r.DualPrimary, r.RTOms, r.Note)
		}
	}
}
