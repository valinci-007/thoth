package server

import (
	"bytes"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"thoth/internal/access"
	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

// checkIndexes verifies every index against its heap: the tree is well
// formed, every entry points to a row version with that key, and every version
// has its entry. Only a dead version may lack one: vacuum deletes the entry
// first and frees the slot after, and a crash can fall in between. No
// statement may be running.
func checkIndexes(e *Engine) error {
	e.vacuumMu.Lock()
	defer e.vacuumMu.Unlock()
	t := e.mgr.Begin()
	defer e.mgr.Abort(t)
	for _, ti := range e.cat.Tables(t) {
		for _, ix := range ti.Indexes {
			n, err := ix.Tree.Check()
			if err != nil {
				return fmt.Errorf("index %s: %w", ix.Name, err)
			}
			entries := map[string]bool{}
			it := ix.Tree.Range(nil, true, nil, true)
			for {
				k, rid, ok, err := it.Next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				entries[string(k)+rid.String()] = true
			}
			if len(entries) != n {
				return fmt.Errorf("index %s: a scan finds %d entries, the tree has %d", ix.Name, len(entries), n)
			}
			for p := uint32(1); p < ti.Heap.Pages(); p++ {
				pg, err := e.pool.Fetch(storage.PageID{File: ti.Heap.FileID, Page: p}, buffer.ModeRead)
				if err != nil {
					return err
				}
				page := bytes.Clone(pg.Data)
				e.pool.Unpin(pg, false)
				for i := 0; i < int(storage.SlotCount(page)); i++ {
					tup := storage.Item(page, i)
					if tup == nil {
						continue
					}
					k, err := access.TupleKey(ti.Cols, ix.Col, tup)
					if err != nil {
						return err
					}
					id := string(k) + storage.RecordID{Page: pg.ID, Slot: uint16(i)}.String()
					xmax := storage.TupleXmax(tup)
					dead := e.mgr.Status(storage.TupleXmin(tup)) == txn.Aborted ||
						xmax != 0 && xmax < e.mgr.Horizon() && e.mgr.Status(xmax) == txn.Committed
					if !entries[id] && !dead {
						return fmt.Errorf("index %s: no entry for the row version at %d:%d", ix.Name, p, i)
					}
					delete(entries, id)
				}
			}
			for id := range entries {
				return fmt.Errorf("index %s: entry %q points to no such row", ix.Name, id)
			}
		}
	}
	return nil
}

func TestUniqueWaitsForOpenTransaction(t *testing.T) {
	e := newTestEngine(t)
	as := actors(t, e, "a", "b")
	a, b := as[0], as[1]
	a.do("CREATE TABLE u (k INT PRIMARY KEY, v INT)")

	a.do("BEGIN; INSERT INTO u VALUES (1, 1)")
	b.do("INSERT INTO u VALUES (2, 2)") // another key goes straight through
	b.blocks("INSERT INTO u VALUES (1, 9)")
	a.do("COMMIT")
	if err := b.finish(); errs.CodeOf(err) != errs.UniqueViolation {
		t.Fatalf("after commit: %v", err)
	}

	a.do("BEGIN; INSERT INTO u VALUES (3, 1)")
	b.blocks("INSERT INTO u VALUES (3, 9)")
	a.do("ROLLBACK")
	if err := b.finish(); err != nil {
		t.Fatalf("after rollback: %v", err)
	}

	a.do("BEGIN; DELETE FROM u WHERE k = 1")
	b.blocks("INSERT INTO u VALUES (1, 5)")
	a.do("COMMIT")
	if err := b.finish(); err != nil {
		t.Fatalf("after the old row was deleted: %v", err)
	}
	b.sees("SELECT k, v FROM u ORDER BY k", "1,5 2,2 3,9")
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
}

func TestUniqueDeadlock(t *testing.T) {
	e := newTestEngine(t)
	as := actors(t, e, "a", "b")
	a, b := as[0], as[1]
	a.do("CREATE TABLE u (k INT PRIMARY KEY)")
	a.do("BEGIN; INSERT INTO u VALUES (1)")
	b.do("BEGIN; INSERT INTO u VALUES (2)")
	a.blocks("INSERT INTO u VALUES (2)")
	b.blocks("INSERT INTO u VALUES (1)")
	if err := b.finish(); errs.CodeOf(err) != errs.Deadlock {
		t.Fatalf("b: %v", err)
	}
	if err := a.finish(); err != nil {
		t.Fatal(err)
	}
}

// Sessions fight over few keys: exactly one insert per key may win.
func TestConcurrentUniqueInserts(t *testing.T) {
	e := newTestEngine(t)
	mustExec(t, e, e.NewSession(), "CREATE TABLE u (k INT PRIMARY KEY, w INT); CREATE INDEX uw ON u (w)")
	const keys, workers = 300, 8
	var mu sync.Mutex
	wins := map[int]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := e.NewSession()
			for _, k := range rand.New(rand.NewSource(int64(w))).Perm(keys) {
				_, err := e.Execute(s, fmt.Sprintf("INSERT INTO u VALUES (%d, %d)", k, w))
				switch {
				case err == nil:
					mu.Lock()
					wins[k]++
					mu.Unlock()
				case errs.CodeOf(err) != errs.UniqueViolation:
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	for k := 0; k < keys; k++ {
		if wins[k] != 1 {
			t.Fatalf("key %d was inserted %d times", k, wins[k])
		}
	}
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
}

// An index scan must return what a sequential scan returns, for random data
// under random changes, for every column type.
func TestIndexScanEqualsSeqScan(t *testing.T) {
	e := newTestEngine(t)
	s := e.NewSession()
	cols := "id INT, i INT, d DOUBLE, b BOOLEAN, s VARCHAR(8), t TIMESTAMP"
	mustExec(t, e, s, "CREATE TABLE plain ("+cols+"); CREATE TABLE fast ("+cols+")")
	rng := rand.New(rand.NewSource(12))
	lit := func(c string) string {
		if rng.Intn(12) == 0 {
			return "NULL"
		}
		switch c {
		case "i":
			return fmt.Sprint(rng.Intn(40) - 20)
		case "d":
			return fmt.Sprintf("%g", float64(rng.Intn(60)-30)/4)
		case "b":
			return []string{"TRUE", "FALSE"}[rng.Intn(2)]
		case "s":
			return "'" + strings.Repeat(string(rune('a'+rng.Intn(4))), rng.Intn(4)) + "'"
		}
		return fmt.Sprintf("TIMESTAMP '%04d-01-01'", 1990+rng.Intn(20))
	}
	both := func(sql string) {
		for _, tab := range []string{"plain", "fast"} {
			mustExec(t, e, s, strings.ReplaceAll(sql, "TAB", tab))
		}
	}
	names := []string{"i", "d", "b", "s", "t"}
	for i := 0; i < 1500; i++ {
		if i == 300 {
			for _, c := range names {
				mustExec(t, e, s, fmt.Sprintf("CREATE INDEX fast_%s ON fast (%s)", c, c))
			}
		}
		c := names[rng.Intn(len(names))]
		switch rng.Intn(6) {
		case 0:
			both(fmt.Sprintf("UPDATE TAB SET %s = %s WHERE id = %d", c, lit(c), rng.Intn(i+1)))
		case 1:
			both(fmt.Sprintf("DELETE FROM TAB WHERE id = %d", rng.Intn(i+1)))
		default:
			both(fmt.Sprintf("INSERT INTO TAB VALUES (%d, %s, %s, %s, %s, %s)", i, lit("i"), lit("d"), lit("b"), lit("s"), lit("t")))
		}
	}
	used := 0
	for i := 0; i < 600; i++ {
		c := names[rng.Intn(len(names))]
		ops := []string{"=", "<", "<=", ">", ">=", "<>"}
		where := fmt.Sprintf("%s %s %s", c, ops[rng.Intn(6)], lit(c))
		if rng.Intn(2) == 0 {
			where += fmt.Sprintf(" AND %s %s %s", c, ops[rng.Intn(6)], lit(c))
		}
		q := "SELECT id FROM TAB WHERE " + where + " ORDER BY id"
		a := render(e.Execute(s, strings.ReplaceAll(q, "TAB", "plain")))
		b := render(e.Execute(s, strings.ReplaceAll(q, "TAB", "fast")))
		if a != b {
			t.Fatalf("%s:\nplain %s\nfast %s", where, a, b)
		}
		if strings.Contains(render(e.Execute(s, "EXPLAIN "+strings.ReplaceAll(q, "TAB", "fast"))), "IndexScan") {
			used++
		}
	}
	if used < 300 {
		t.Fatalf("only %d of 600 queries used an index", used)
	}
	if err := checkIndexes(e); err != nil {
		t.Fatal(err)
	}
}

// loadRows inserts n rows (i, i % 1000, 'row i') in batches.
func loadRows(t testing.TB, e *Engine, s *Session, table string, n int) {
	t.Helper()
	const batch = 5000
	for i := 0; i < n; i += batch {
		var b strings.Builder
		fmt.Fprintf(&b, "INSERT INTO %s VALUES ", table)
		for j := i; j < min(i+batch, n); j++ {
			if j > i {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,%d,'row %d')", j, j%1000, j)
		}
		mustExec(t, e, s, b.String())
	}
}

// Acceptance check for M8: a point lookup on 1M rows reads under 10 pages.
func TestPointLookupPages(t *testing.T) {
	rows := 1_000_000
	if testing.Short() {
		rows = 50_000
	}
	e := newTestEngine(t)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE big (id INT PRIMARY KEY, g INT, s VARCHAR(20))")
	loadRows(t, e, s, "big", rows)
	rng := rand.New(rand.NewSource(1))
	worst := uint64(0)
	for i := 0; i < 200; i++ {
		id := rng.Intn(rows)
		before := e.pool.Hits.Load() + e.pool.Misses.Load()
		if got := scalar(t, e, s, fmt.Sprintf("SELECT s FROM big WHERE id = %d", id)); got != fmt.Sprintf("'row %d'", id) {
			t.Fatalf("id %d: %s", id, got)
		}
		worst = max(worst, e.pool.Hits.Load()+e.pool.Misses.Load()-before)
	}
	if worst >= 10 {
		t.Fatalf("a lookup touched %d pages", worst)
	}
	t.Logf("a lookup on %d rows touches at most %d pages", rows, worst)
	if !testing.Short() {
		mustExec(t, e, s, "CREATE INDEX big_g ON big (g)")
		if n := len(mustExec(t, e, s, "SELECT id FROM big WHERE g = 7").Rows); n != rows/1000 {
			t.Fatalf("%d rows by secondary index", n)
		}
	}
}
