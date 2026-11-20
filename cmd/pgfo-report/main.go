// Command pgfo-report is `pgfo report` without the Linux-only parts, so
// the results tables can be regenerated on any OS from the JSONL records.
//
//	go run ./cmd/pgfo-report [--check] [--out results/RESULTS.md] results/runs.jsonl results/bugs.jsonl
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/EsmeAbha/postgres-ha-auto-failover/internal/chaos"
)

func main() {
	out := flag.String("out", "", "write markdown here (default stdout)")
	check := flag.Bool("check", false, "exit 1 if any sync-mode run of the correct build lost a write, had two primaries or did not converge")
	flag.Parse()
	if *check {
		if err := chaos.Check(flag.Args()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("check passed")
		return
	}
	w := os.Stdout
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		w = f
	}
	if err := chaos.Report(flag.Args(), w); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
