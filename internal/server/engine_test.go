package server

import (
	"fmt"
	"testing"
)

// mustExec runs SQL that has to succeed and returns the last result.
func mustExec(t testing.TB, e *Engine, s *Session, sql string) Result {
	t.Helper()
	rs, err := e.Execute(s, sql)
	if err != nil {
		t.Fatalf("%.200s: %v", sql, err)
	}
	if len(rs) == 0 {
		return Result{}
	}
	return rs[len(rs)-1]
}

// scalar runs a query that returns one value.
func scalar(t testing.TB, e *Engine, s *Session, sql string) string {
	t.Helper()
	r := mustExec(t, e, s, sql)
	if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
		t.Fatalf("%s: %d rows", sql, len(r.Rows))
	}
	return r.Rows[0][0].String()
}

func TestDataSurvivesCleanReopen(t *testing.T) {
	dir := t.TempDir()
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		e := openTest(t, dir)
		s := e.NewSession()
		if round == 0 {
			mustExec(t, e, s, "CREATE TABLE t (round INT, s VARCHAR(50))")
		}
		for i := 0; i < 500; i++ {
			mustExec(t, e, s, fmt.Sprintf("INSERT INTO t VALUES (%d, 'value %d')", round, i))
		}
		if r := mustExec(t, e, s, "SELECT * FROM t"); len(r.Rows) != 500*(round+1) {
			t.Fatalf("round %d: %d rows", round, len(r.Rows))
		}
		mustExec(t, e, s, fmt.Sprintf("CREATE TABLE extra%d (a INT)", round))
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInitRefusesExistingDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	if err := InitDatabase(dir); err == nil {
		t.Fatal("init overwrote a data directory")
	}
}
