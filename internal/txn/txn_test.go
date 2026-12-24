package txn

import (
	"sync"
	"testing"
	"time"

	"thoth/internal/errs"
	"thoth/internal/storage"
)

func newManager(t testing.TB) *Manager {
	m := NewManager(2, NewStatusTable())
	t.Cleanup(m.Close)
	return m
}

func tuple(xmin, xmax uint64) []byte {
	b := make([]byte, storage.TupleHeaderSize)
	storage.SetTupleXmin(b, xmin)
	storage.SetTupleXmax(b, xmax)
	return b
}

// The visibility rule, case by case, with and without hint bits.
func TestVisibility(t *testing.T) {
	m := newManager(t)
	committed, aborted, running := m.Begin(), m.Begin(), m.Begin()
	m.Commit(committed)
	m.Abort(aborted)
	me := m.Begin()
	me.Snapshot()
	m.Commit(running) // finished after my snapshot
	later := m.Begin()
	m.Commit(later)
	open := m.Begin()

	for _, c := range []struct {
		name       string
		xmin, xmax uint64
		want       bool
	}{
		{"committed before", committed.ID, 0, true},
		{"bootstrap", BootstrapID, 0, true},
		{"inserter aborted", aborted.ID, 0, false},
		{"inserter was running at my snapshot", running.ID, 0, false},
		{"inserter started later", later.ID, 0, false},
		{"inserter still open", open.ID, 0, false},
		{"my own insert", me.ID, 0, true},
		{"my own insert, deleted by me", me.ID, me.ID, false},
		{"deleted by me", committed.ID, me.ID, false},
		{"deleted before", BootstrapID, committed.ID, false},
		{"deleter aborted", committed.ID, aborted.ID, true},
		{"deleter was running at my snapshot", committed.ID, running.ID, true},
		{"deleter started later", committed.ID, later.ID, true},
		{"deleter still open", committed.ID, open.ID, true},
	} {
		tup := tuple(c.xmin, c.xmax)
		if got := me.Visible(tup); got != c.want {
			t.Errorf("%s: visible = %v", c.name, got)
		}
		m.SetHints(tup)
		if got, hint := me.VisibleIn(me.Snapshot(), tup); got != c.want || hint {
			t.Errorf("%s with hints: visible = %v, wants more hints = %v", c.name, got, hint)
		}
	}
}

func TestHorizon(t *testing.T) {
	m := newManager(t)
	a := m.Begin()
	b := m.Begin()
	b.Snapshot() // still considers a running
	m.Commit(a)
	if h := m.Horizon(); h != a.ID {
		t.Fatalf("horizon %d, want %d", h, a.ID)
	}
	m.Commit(b)
	if h := m.Horizon(); h != m.NextID() {
		t.Fatalf("horizon %d, want %d", h, m.NextID())
	}
}

func TestStatusTableSaveLoad(t *testing.T) {
	dir := t.TempDir()
	s := NewStatusTable()
	for id := uint64(2); id < 200_000; id++ {
		s.Set(id, Status(id%3))
	}
	if err := s.Save(dir); err != nil {
		t.Fatal(err)
	}
	got, err := LoadStatusTable(dir)
	if err != nil {
		t.Fatal(err)
	}
	for id := uint64(2); id < 200_000; id++ {
		if got.Get(id) != Status(id%3) {
			t.Fatalf("txid %d: %d", id, got.Get(id))
		}
	}
	if got.Get(1<<40) != InProgress {
		t.Fatal("unknown id should be in progress")
	}
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if f() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", what)
}

func TestTableLocks(t *testing.T) {
	m := newManager(t)
	a, b, c := m.Begin(), m.Begin(), m.Begin()
	if a.Lock(7, Shared) != nil || b.Lock(7, Shared) != nil {
		t.Fatal("shared locks conflict")
	}
	got := make(chan string, 3)
	go func() { c.Lock(7, Exclusive); got <- "exclusive" }()
	eventually(t, "c waits", func() bool { return len(m.Waits()) == 1 })
	d := m.Begin()
	go func() { d.Lock(7, Shared); got <- "shared" }()
	eventually(t, "d queues behind c", func() bool { return len(m.Waits()) == 2 })
	m.Commit(a)
	select {
	case x := <-got:
		t.Fatalf("%s lock granted too early", x)
	case <-time.After(20 * time.Millisecond):
	}
	m.Commit(b)
	if x := <-got; x != "exclusive" {
		t.Fatalf("%s lock came first", x)
	}
	m.Commit(c)
	if x := <-got; x != "shared" {
		t.Fatal(x)
	}
	m.Commit(d)
	if len(m.locks) != 0 {
		t.Fatalf("%d locks left", len(m.locks))
	}
}

// Two holders of a shared lock that both want it exclusively.
func TestUpgradeDeadlock(t *testing.T) {
	m := newManager(t)
	a, b := m.Begin(), m.Begin()
	a.Lock(7, Shared)
	b.Lock(7, Shared)
	var wg sync.WaitGroup
	var errA, errB error
	wg.Add(2)
	go func() { defer wg.Done(); errA = a.Lock(7, Exclusive); m.Commit(a) }()
	go func() {
		defer wg.Done()
		if errB = b.Lock(7, Exclusive); errB != nil {
			m.Abort(b)
		}
	}()
	eventually(t, "both wait", func() bool { return len(m.Waits()) == 2 })
	if n := m.breakDeadlocks(); n != 1 {
		t.Fatalf("%d victims", n)
	}
	wg.Wait()
	if errA != nil || errs.CodeOf(errB) != errs.Deadlock {
		t.Fatalf("a: %v, b: %v; the youngest must be the victim", errA, errB)
	}
}

// Many transactions locking tables in random order must all finish.
func TestLockStress(t *testing.T) {
	m := newManager(t)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				m.breakDeadlocks()
			}
		}
	}()
	defer close(stop)
	var holders [4]struct {
		sync.Mutex
		shared, excl int
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				tx := m.Begin()
				var mine [4]LockMode
				ok := true
				for k := 0; k < 3 && ok; k++ {
					tab := (w*7 + i*(k+1) + k) % 4
					mode := Shared
					if (w+i+k)%3 == 0 {
						mode = Exclusive
					}
					if tx.Lock(uint32(tab+1), mode) != nil {
						ok = false
						break
					}
					h := &holders[tab]
					h.Lock()
					if mine[tab] < mode {
						if mine[tab] == Shared {
							h.shared--
						}
						if mode == Shared {
							h.shared++
						} else {
							h.excl++
						}
						mine[tab] = mode
					}
					if h.excl > 1 || h.excl == 1 && h.shared > 0 {
						t.Errorf("conflicting holders: %d shared, %d exclusive", h.shared, h.excl)
					}
					h.Unlock()
				}
				for tab, mode := range mine {
					h := &holders[tab]
					h.Lock()
					if mode == Shared {
						h.shared--
					} else if mode == Exclusive {
						h.excl--
					}
					h.Unlock()
				}
				if ok {
					m.Commit(tx)
				} else {
					m.Abort(tx)
				}
			}
		}()
	}
	wg.Wait()
}

// data/xact may know ids that recovery hands out again; they must start fresh.
func TestSettleForgetsReusedIDs(t *testing.T) {
	s := NewStatusTable()
	s.Set(5, Committed)
	s.Set(12, Committed)
	s.Set(13, Aborted)
	if n := s.Settle(10); n != 7 { // 2..9 without 5
		t.Fatalf("%d transactions aborted", n)
	}
	for id, want := range map[uint64]Status{1: Committed, 5: Committed, 6: Aborted, 9: Aborted, 10: InProgress, 12: InProgress, 13: InProgress} {
		if s.Get(id) != want {
			t.Errorf("txid %d: status %d, want %d", id, s.Get(id), want)
		}
	}
}
