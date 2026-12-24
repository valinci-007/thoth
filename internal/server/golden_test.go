package server

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"thoth/internal/config"
	"thoth/internal/errs"
	"thoth/internal/sql"
)

var update = flag.Bool("update", false, "rewrite the golden files")

type configT = config.Config

func testConfig() config.Config {
	c := config.Default()
	c.BufferPoolMB = 4
	return c
}

func openTest(t testing.TB, dir string) *Engine {
	t.Helper()
	e, err := OpenEngine(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func newTestEngine(t testing.TB) *Engine {
	t.Helper()
	dir := t.TempDir()
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	e := openTest(t, dir)
	t.Cleanup(func() { e.Close() })
	return e
}

// render formats results the way the golden files store them.
func render(rs []Result, err error) string {
	var b strings.Builder
	for _, r := range rs {
		if r.Columns != nil {
			var h []string
			for _, c := range r.Columns {
				h = append(h, c.Name+" "+c.Type.String())
			}
			fmt.Fprintf(&b, "%s\n", strings.Join(h, " | "))
			for _, row := range r.Rows {
				var v []string
				for _, x := range row {
					if x.Null {
						v = append(v, "NULL")
					} else {
						v = append(v, x.Text())
					}
				}
				fmt.Fprintf(&b, "%s\n", strings.Join(v, " | "))
			}
		}
		fmt.Fprintf(&b, "-- %s\n", r.Tag)
	}
	if err != nil {
		fmt.Fprintf(&b, "-- ERROR %s: %s\n", errs.CodeOf(err), errs.MessageOf(err))
	}
	return b.String()
}

// Every testdata/sql/*.sql file runs statement by statement in a fresh
// database; the output must equal the .out file next to it.
func TestGolden(t *testing.T) {
	files, _ := filepath.Glob("../../testdata/sql/*.sql")
	if len(files) == 0 {
		t.Fatal("no golden files")
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".sql"), func(t *testing.T) {
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			e := newTestEngine(t)
			s := e.NewSession()
			stmts, rest := sql.Split(string(src))
			if rest != "" {
				t.Fatalf("unterminated statement: %q", rest)
			}
			var b strings.Builder
			for _, st := range stmts {
				fmt.Fprintf(&b, "%s;\n%s\n", st, render(e.Execute(s, st)))
			}
			golden := strings.TrimSuffix(f, ".sql") + ".out"
			if *update {
				if err := os.WriteFile(golden, []byte(b.String()), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatal(err)
			}
			if got := b.String(); got != string(want) {
				g, w := strings.Split(got, "\n"), strings.Split(string(want), "\n")
				for i := range g {
					if i >= len(w) || g[i] != w[i] {
						t.Fatalf("%s line %d:\n got: %s\nwant: %s", golden, i+1, g[i], append(w, "<end>")[min(i, len(w))])
					}
				}
				t.Fatalf("%s: output is shorter than expected", golden)
			}
		})
	}
}
