//go:build linux

package pg

import "testing"

func TestLSN(t *testing.T) {
	v, err := ParseLSN("16/B374D848")
	if err != nil || v != 0x16B374D848 || FormatLSN(v) != "16/B374D848" {
		t.Fatalf("%x %v %s", v, err, FormatLSN(v))
	}
	if _, err := ParseLSN("nope"); err == nil {
		t.Fatal("bad lsn accepted")
	}
}

func TestForkPoint(t *testing.T) {
	// The format of a real 00000003.history file.
	h := "1\t0/4066448\tno recovery target specified\n\n2\t0/5A1B2C8\tno recovery target specified\n"
	if got := ForkPoint(h); got != 0x5A1B2C8 {
		t.Fatalf("fork %s", FormatLSN(got))
	}
	if ForkPoint("") != 0 {
		t.Fatal("empty history")
	}
}
