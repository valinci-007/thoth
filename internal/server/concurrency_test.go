package server

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"thoth/internal/errs"
)

// actor drives one session step by step from the test goroutine.
type actor struct {
	t    *testing.T
	e    *Engine
	s    *Session
	name string
	wait chan error
	res  []Result
}

func actors(t *testing.T, e *Engine, names ...string) []*actor {
	var out []*actor
	for _, n := range names {
		out = append(out, &actor{t: t, e: e, s: e.NewSession(), name: n})
	}
	return out
}

// do runs SQL that must succeed without blocking on another session.
func (a *actor) do(sql string) Result {
	a.t.Helper()
	a.start(sql)
	if err := a.finish(); err != nil {
		a.t.Fatalf("%s: %s: %v", a.name, sql, err)
	}
	if len(a.res) == 0 {
		return Result{}
	}
	return a.res[len(a.res)-1]
}

// fails runs SQL that must fail with the given code.
func (a *actor) fails(sql, code string) {
	a.t.Helper()
	a.start(sql)
	if err := a.finish(); errs.CodeOf(err) != code || err == nil {
		a.t.Fatalf("%s: %s: err = %v, want %s", a.name, sql, err, code)
	}
}

func (a *actor) start(sql string) {
	a.wait = make(chan error, 1)
	go func() {
		rs, err := a.e.Execute(a.s, sql)
		a.res = rs
		a.wait <- err
	}()
}

// blocks starts SQL that must wait for another transaction.
func (a *actor) blocks(sql string) {
	a.t.Helper()
	before := len(a.e.mgr.Waits())
	a.start(sql)
	for i := 0; i < 1000; i++ {
		if len(a.e.mgr.Waits()) > before {
			return
		}
		select {
		case err := <-a.wait:
			a.t.Fatalf("%s: %s did not wait (err %v)", a.name, sql, err)
		case <-time.After(time.Millisecond):
		}
	}
	a.t.Fatalf("%s: %s neither waits nor ends", a.name, sql)
}

func (a *actor) finish() error {
	a.t.Helper()
	select {
	case err := <-a.wait:
		return err
	case <-time.After(10 * time.Second):
		a.t.Fatalf("%s hangs", a.name)
		return nil
	}
}

func (a *actor) sees(sql, want string) {
	a.t.Helper()
	var got []string
	for _, r := range a.do(sql).Rows {
		var f []string
		for _, v := range r {
			f = append(f, v.String())
		}
		got = append(got, strings.Join(f, ","))
	}
	if g := strings.Join(got, " "); g != want {
		a.t.Fatalf("%s: %s = %q, want %q", a.name, sql, g, want)
	}
}

func setupAccounts(t *testing.T) (*Engine, *actor, *actor, *actor) {
	e := newTestEngine(t)
	as := actors(t, e, "a", "b", "c")
	as[0].do("CREATE TABLE acc (id INT, bal INT); INSERT INTO acc VALUES (1, 100), (2, 200)")
	return e, as[0], as[1], as[2]
}

const all = "SELECT id, bal FROM acc ORDER BY id"

func TestNoDirtyRead(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 0; INSERT INTO acc VALUES (3, 1); DELETE FROM acc WHERE id = 2")
	b.sees(all, "1,100 2,200")
	a.sees(all, "1,0 3,1")
	a.do("ROLLBACK")
	b.sees(all, "1,100 2,200")
	a.sees(all, "1,100 2,200")
}

func TestRepeatableReadAndNoPhantoms(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN")
	a.sees(all, "1,100 2,200")
	b.do("UPDATE acc SET bal = 1 WHERE id = 1; INSERT INTO acc VALUES (3, 300); DELETE FROM acc WHERE id = 2")
	a.sees(all, "1,100 2,200")
	a.do("COMMIT")
	a.sees(all, "1,1 3,300")
}

// The snapshot is taken at the first statement, not at BEGIN.
func TestSnapshotTakenAtFirstStatement(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN")
	b.do("UPDATE acc SET bal = 1 WHERE id = 1")
	a.do("INSERT INTO acc VALUES (9, 9)") // first statement
	b.do("UPDATE acc SET bal = 2 WHERE id = 1")
	a.sees(all, "1,1 2,200 9,9")
	a.do("COMMIT")
}

func TestLostUpdateRejected(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN")
	b.do("BEGIN")
	a.sees("SELECT bal FROM acc WHERE id = 1", "100")
	b.sees("SELECT bal FROM acc WHERE id = 1", "100")
	a.do("UPDATE acc SET bal = 110 WHERE id = 1")
	b.blocks("UPDATE acc SET bal = 120 WHERE id = 1")
	a.do("COMMIT")
	if err := b.finish(); errs.CodeOf(err) != errs.SerializationFailure {
		t.Fatalf("second updater: %v, want 40001", err)
	}
	b.fails("SELECT 1", errs.FailedTransaction)
	b.do("ROLLBACK")
	b.sees(all, "1,110 2,200")

	// Without overlap in time the conflict is found without waiting.
	a.do("BEGIN")
	a.sees("SELECT bal FROM acc WHERE id = 1", "110")
	b.do("DELETE FROM acc WHERE id = 1")
	a.fails("UPDATE acc SET bal = 0 WHERE id = 1", errs.SerializationFailure)
	a.do("ROLLBACK")
}

func TestWaiterProceedsAfterAbort(t *testing.T) {
	_, a, b, c := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 1 WHERE id = 1")
	b.blocks("UPDATE acc SET bal = bal + 5 WHERE id = 1")
	c.sees(all, "1,100 2,200") // readers never wait
	a.do("ROLLBACK")
	if err := b.finish(); err != nil {
		t.Fatal(err)
	}
	c.sees(all, "1,105 2,200")
}

func TestDifferentRowsDoNotConflict(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 1 WHERE id = 1")
	b.do("BEGIN; UPDATE acc SET bal = 2 WHERE id = 2; COMMIT")
	a.do("COMMIT")
	a.sees(all, "1,1 2,2")
}

func TestDeadlockAbortsYoungest(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 1 WHERE id = 1")
	b.do("BEGIN; UPDATE acc SET bal = 2 WHERE id = 2")
	a.blocks("UPDATE acc SET bal = 1 WHERE id = 2")
	b.blocks("UPDATE acc SET bal = 2 WHERE id = 1")
	if err := b.finish(); errs.CodeOf(err) != errs.Deadlock {
		t.Fatalf("b (youngest): %v, want 40P01", err)
	}
	if err := a.finish(); err != nil {
		t.Fatalf("a should go on once b is gone: %v", err)
	}
	a.do("COMMIT")
	b.do("ROLLBACK")
	b.sees(all, "1,1 2,1")
}

func TestThreeWayDeadlock(t *testing.T) {
	_, a, b, c := setupAccounts(t)
	a.do("INSERT INTO acc VALUES (3, 300)")
	for i, x := range []*actor{a, b, c} {
		x.do(fmt.Sprintf("BEGIN; UPDATE acc SET bal = 0 WHERE id = %d", i+1))
	}
	a.blocks("UPDATE acc SET bal = 0 WHERE id = 2")
	b.blocks("UPDATE acc SET bal = 0 WHERE id = 3")
	c.blocks("UPDATE acc SET bal = 0 WHERE id = 1")
	if err := c.finish(); errs.CodeOf(err) != errs.Deadlock {
		t.Fatalf("c: %v", err)
	}
	if err := b.finish(); err != nil {
		t.Fatal(err)
	}
	b.do("ROLLBACK")
	if err := a.finish(); err != nil {
		t.Fatal(err)
	}
	a.do("COMMIT")
}

func TestDDLWaitsForReaders(t *testing.T) {
	_, a, b, c := setupAccounts(t)
	a.do("BEGIN")
	a.sees("SELECT bal FROM acc WHERE id = 1", "100")
	b.blocks("DROP TABLE acc")
	c.blocks("SELECT * FROM acc") // queues behind the DROP
	a.sees("SELECT bal FROM acc WHERE id = 2", "200")
	a.do("COMMIT")
	if err := b.finish(); err != nil {
		t.Fatal(err)
	}
	if err := c.finish(); errs.CodeOf(err) != errs.UndefinedTable {
		t.Fatalf("c: %v", err)
	}
}

func TestUncommittedDDLIsPrivate(t *testing.T) {
	_, a, b, _ := setupAccounts(t)
	a.do("BEGIN; CREATE TABLE n (x INT); INSERT INTO n VALUES (1)")
	b.fails("SELECT * FROM n", errs.UndefinedTable)
	b.blocks("CREATE TABLE n (y INT)")
	a.do("COMMIT")
	if err := b.finish(); errs.CodeOf(err) != errs.DuplicateTable {
		t.Fatalf("b: %v", err)
	}
	b.sees("SELECT * FROM n", "1")
}

func TestEndSessionRollsBack(t *testing.T) {
	e, a, b, _ := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 0")
	b.blocks("UPDATE acc SET bal = bal + 1")
	e.EndSession(a.s)
	if err := b.finish(); err != nil {
		t.Fatal(err)
	}
	b.sees(all, "1,101 2,201")
}

func TestCancelWakesWaiter(t *testing.T) {
	e, a, b, _ := setupAccounts(t)
	a.do("BEGIN; UPDATE acc SET bal = 0")
	b.blocks("UPDATE acc SET bal = 1")
	e.Cancel(b.s)
	if err := b.finish(); errs.CodeOf(err) != errs.Shutdown {
		t.Fatalf("b: %v", err)
	}
	a.do("ROLLBACK")
}

// Random transfers from several sessions: every snapshot shows the same total.
func TestConcurrentTransfersKeepTotal(t *testing.T) {
	e := newTestEngine(t)
	const accounts, workers = 20, 6
	setup := e.NewSession()
	mustExec(t, e, setup, "CREATE TABLE acc (id INT, bal INT)")
	for i := 0; i < accounts; i++ {
		mustExec(t, e, setup, fmt.Sprintf("INSERT INTO acc VALUES (%d, 1000)", i))
	}
	end := time.Now().Add(2 * time.Second)
	var done, retried atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			s := e.NewSession()
			defer e.EndSession(s)
			for time.Now().Before(end) {
				from, to, amt := rng.Intn(accounts), rng.Intn(accounts), rng.Intn(50)
				_, err := e.Execute(s, fmt.Sprintf(`BEGIN; UPDATE acc SET bal = bal - %d WHERE id = %d;
					UPDATE acc SET bal = bal + %d WHERE id = %d; COMMIT`, amt, from, amt, to))
				switch errs.CodeOf(err) {
				case errs.SerializationFailure, errs.Deadlock:
					retried.Add(1)
					e.Execute(s, "ROLLBACK")
				default:
					if err != nil {
						t.Error(err)
						return
					}
					done.Add(1)
				}
			}
		}()
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := e.NewSession()
			for time.Now().Before(end) {
				res, err := e.Execute(s, "SELECT bal FROM acc")
				if err != nil {
					t.Error(err)
					return
				}
				sum := int64(0)
				for _, row := range res[0].Rows {
					sum += row[0].I
				}
				if sum != accounts*1000 || len(res[0].Rows) != accounts {
					t.Errorf("a snapshot shows %d rows with total %d", len(res[0].Rows), sum)
					return
				}
			}
		}()
	}
	wg.Wait()
	if done.Load() == 0 {
		t.Fatal("no transfer succeeded")
	}
	t.Logf("%d transfers, %d conflicts", done.Load(), retried.Load())
}
