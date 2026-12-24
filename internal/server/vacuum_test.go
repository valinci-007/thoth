package server

import (
	"bytes"
	"fmt"
	"log/slog"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"thoth/internal/errs"
)

func tablePages(t testing.TB, e *Engine, name string) (heap, index uint32) {
	t.Helper()
	tx := e.mgr.Begin()
	defer e.mgr.Commit(tx)
	ti, err := e.cat.Table(tx, name)
	if err != nil {
		t.Fatal(err)
	}
	for _, ix := range ti.Indexes {
		n, _ := e.disk.NumPages(ix.FileID)
		index += n
	}
	return ti.Heap.Pages(), index
}

// Acceptance check for M10: a table updated 1M times stays within 2x its live
// size.
func TestMillionUpdatesStaySmall(t *testing.T) {
	const rows, batch = 10_000, 1000
	updates := 1_000_000
	if testing.Short() {
		updates = 100_000
	}
	e := newTestEngine(t)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, g INT, s VARCHAR(20)); CREATE INDEX t_g ON t (g)")
	loadRows(t, e, s, "t", rows)
	live, liveIx := tablePages(t, e, "t")
	for n := 0; n < updates; n += batch {
		lo := n % rows
		mustExec(t, e, s, fmt.Sprintf("UPDATE t SET g = g + 1 WHERE id >= %d AND id < %d", lo, lo+batch))
	}
	mustExec(t, e, s, "VACUUM t")
	heap, index := tablePages(t, e, "t")
	t.Logf("%d updates: heap %d pages (live %d), indexes %d pages (live %d)", updates, heap, live, index, liveIx)
	if heap > 2*live {
		t.Fatalf("the heap has %d pages, its live rows need %d", heap, live)
	}
	if index > 4*liveIx {
		t.Fatalf("the indexes have %d pages, they started with %d", index, liveIx)
	}
	if got := scalar(t, e, s, "SELECT COUNT(*) FROM t"); got != fmt.Sprint(rows) {
		t.Fatalf("%s rows", got)
	}
	if got, want := scalar(t, e, s, "SELECT SUM(g) FROM t"), fmt.Sprint(rows/1000*(999*1000/2)+updates); got != want {
		t.Fatalf("sum %s, want %s", got, want)
	}
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
	if h := scalar(t, e, s, "SELECT buffer_hit_rate FROM sys_stats"); h < "0.5" || h > "1" {
		t.Fatalf("buffer hit rate %s", h)
	}
}

func TestVacuumRespectsSnapshots(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN")
	a.sees(all, "1,100 2,200")
	for i := 0; i < 200; i++ {
		b.do("UPDATE acc SET bal = bal + 1")
	}
	b.do("DELETE FROM acc WHERE id = 2; VACUUM acc")
	a.sees(all, "1,100 2,200")
	b.sees(all, "1,300")
	a.do("COMMIT")
	b.do("VACUUM acc")
	b.sees(all, "1,300")
	if tx := b.e.mgr.Begin(); true {
		ti, _ := b.e.cat.Table(tx, "acc")
		if n := ti.Heap.Rows.Load(); n != 1 {
			t.Fatalf("%d versions stored after vacuum, want 1", n)
		}
		b.e.mgr.Commit(tx)
	}
}

func TestVacuumRemovesAbortedInserts(t *testing.T) {
	e := newTestEngine(t)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, g INT, s VARCHAR(20))")
	loadRows(t, e, s, "t", 1000)
	before, _ := tablePages(t, e, "t")
	for i := 0; i < 20; i++ {
		mustExec(t, e, s, "BEGIN")
		var v []string
		for j := 0; j < 1000; j++ {
			v = append(v, fmt.Sprintf("(%d, 0, 'x')", 5000+j))
		}
		mustExec(t, e, s, "INSERT INTO t VALUES "+strings.Join(v, ","))
		mustExec(t, e, s, "ROLLBACK; VACUUM t")
	}
	if after, _ := tablePages(t, e, "t"); after > 3*before {
		t.Fatalf("aborted inserts blew the table up from %d to %d pages", before, after)
	}
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
}

// Writers, readers and vacuum at full speed; every snapshot must stay whole.
func TestVacuumUnderLoad(t *testing.T) {
	e := newTestEngine(t)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE t (id INT PRIMARY KEY, g INT, s VARCHAR(20)); CREATE INDEX t_g ON t (g)")
	const rows = 400
	loadRows(t, e, s, "t", rows)
	end := time.Now().Add(2 * time.Second)
	var wg sync.WaitGroup
	run := func(f func(s *Session, rng *rand.Rand) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := e.NewSession()
			defer e.EndSession(s)
			rng := rand.New(rand.NewSource(int64(s.ID)))
			for time.Now().Before(end) {
				if err := f(s, rng); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for w := 0; w < 3; w++ {
		run(func(s *Session, rng *rand.Rand) error { // move value between two rows
			a, b, d := rng.Intn(rows), rng.Intn(rows), rng.Intn(50)
			_, err := e.Execute(s, fmt.Sprintf("BEGIN; UPDATE t SET g = g - %d WHERE id = %d; UPDATE t SET g = g + %d WHERE id = %d; COMMIT", d, a, d, b))
			if c := errs.CodeOf(err); c == errs.SerializationFailure || c == errs.Deadlock {
				_, err = e.Execute(s, "ROLLBACK")
			}
			return err
		})
	}
	for r := 0; r < 2; r++ {
		run(func(s *Session, rng *rand.Rand) error {
			// The same snapshot through the heap and through an index.
			rs, err := e.Execute(s, "BEGIN; SELECT COUNT(*), SUM(g) FROM t; SELECT COUNT(*), SUM(g) FROM t WHERE g > -1000000; COMMIT")
			if err != nil {
				return err
			}
			for _, r := range rs[1:3] {
				if r.Rows[0][0].I != rows || r.Rows[0][1].I != rows*(rows-1)/2 {
					return fmt.Errorf("snapshot shows %v rows with sum %v", r.Rows[0][0], r.Rows[0][1])
				}
			}
			return nil
		})
	}
	run(func(s *Session, _ *rand.Rand) error { _, err := e.Execute(s, "VACUUM"); return err })
	wg.Wait()
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
}

func TestDroppedFilesGoWithVacuum(t *testing.T) {
	e := newTestEngine(t)
	as := actors(t, e, "a", "b")
	a, b := as[0], as[1]
	a.do("CREATE TABLE t (id INT PRIMARY KEY); CREATE TABLE keep (x INT)")
	files := len(e.disk.FileIDs())
	b.do("BEGIN")
	b.sees("SELECT * FROM keep", "") // an older snapshot
	a.do("DROP TABLE t; VACUUM")
	if n := len(e.disk.FileIDs()); n != files {
		t.Fatalf("%d files while an older snapshot is open, want %d", n, files)
	}
	b.do("COMMIT")
	a.do("VACUUM")
	if n := len(e.disk.FileIDs()); n != files-2 {
		t.Fatalf("%d files after the vacuum, want %d", n, files-2)
	}
	a.do("BEGIN")
	a.fails("VACUUM", errs.ActiveTransaction)
	a.do("ROLLBACK")
	a.fails("VACUUM missing", errs.UndefinedTable)
}

func TestSystemViews(t *testing.T) {
	_, a, b, c := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 1 WHERE id = 1")
	b.blocks("UPDATE acc SET bal = 2 WHERE id = 1")
	r := c.do("SELECT txid, waits_for, table_id, mode FROM sys_locks")
	if len(r.Rows) != 1 || r.Rows[0][0].I != int64(b.s.txn.ID) || r.Rows[0][1].I != int64(a.s.txn.ID) || !r.Rows[0][2].Null {
		t.Fatalf("sys_locks: %v", r.Rows)
	}
	r = c.do("SELECT session_id, state, query FROM sys_sessions WHERE txid IS NOT NULL ORDER BY session_id")
	if len(r.Rows) != 3 || r.Rows[0][1].S != "idle in transaction" || r.Rows[1][1].S != "active" || r.Rows[1][2].S != "UPDATE acc SET bal = 2 WHERE id = 1" {
		t.Fatalf("sys_sessions: %v", r.Rows)
	}
	a.do("COMMIT")
	b.finish()
	r = c.do("SELECT commits, aborts, wal_bytes, pages_written FROM sys_stats")
	if v := r.Rows[0]; v[0].I == 0 || v[1].I == 0 || v[2].I == 0 {
		t.Fatalf("sys_stats: %v", v)
	}
	c.fails("DELETE FROM sys_stats", errs.InsufficientRights)
	c.fails("CREATE TABLE sys_mine (a INT)", errs.InsufficientRights)
}

func TestSlowQueryIsLogged(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	e, a, b, _ := setupAccounts(t)
	e.log = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), nil))
	a.do("BEGIN; UPDATE acc SET bal = 1 WHERE id = 1")
	b.blocks("UPDATE acc SET bal = 2 WHERE id = 1")
	time.Sleep(slowQuery)
	a.do("ROLLBACK")
	b.finish()
	mu.Lock()
	defer mu.Unlock()
	if s := buf.String(); strings.Count(s, "slow query") != 1 || !strings.Contains(s, "bal = 2") {
		t.Fatalf("log: %s", s)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
