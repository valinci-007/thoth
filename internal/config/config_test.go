package config

import (
	"os"
	"testing"
)

func TestRoundTripAndOverride(t *testing.T) {
	dir := t.TempDir()
	c := Default()
	c.Port = 6000
	os.WriteFile(Path(dir), []byte(c.String()), 0o644)
	got, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Fatalf("got %+v want %+v", got, c)
	}
	rest, err := got.ApplyFlags([]string{"--port=7000", "--data=./d", "x"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Port != 7000 || len(rest) != 2 {
		t.Fatalf("override failed: %+v %v", got, rest)
	}
	if err := got.Set("nope", "1"); err == nil {
		t.Fatal("unknown key accepted")
	}
}
