package txn

import (
	"slices"
	"time"
)

// LockMode is the strength of a table lock.
type LockMode uint8

// Table lock modes. Shared is for SELECT and row changes, Exclusive for DDL.
const (
	Shared    LockMode = 1
	Exclusive LockMode = 2
)

func (m LockMode) String() string {
	if m == Exclusive {
		return "EXCLUSIVE"
	}
	return "SHARED"
}

func conflict(a, b LockMode) bool { return a == Exclusive || b == Exclusive }

// DDLLock is a lock id that no table has. DDL takes it exclusively, so schema
// changes run one transaction at a time.
const DDLLock uint32 = 0

type tableLock struct {
	holders map[*Txn]LockMode
	queue   []*lockRequest
}

type lockRequest struct {
	t       *Txn
	table   uint32
	mode    LockMode
	granted chan struct{}
}

// Lock takes a table lock and keeps it until t ends. Waiting requests are
// served in order, except that a holder asking for more goes first.
func (t *Txn) Lock(table uint32, mode LockMode) error {
	m := t.mgr
	m.waitMu.Lock()
	if t.held[table] >= mode {
		m.waitMu.Unlock()
		return nil
	}
	l := m.locks[table]
	if l == nil {
		l = &tableLock{holders: map[*Txn]LockMode{}}
		m.locks[table] = l
	}
	upgrade := t.held[table] != 0
	if l.free(t, mode) && (upgrade || len(l.queue) == 0) {
		l.holders[t], t.held[table] = mode, mode
		m.waitMu.Unlock()
		return nil
	}
	r := &lockRequest{t, table, mode, make(chan struct{})}
	if upgrade {
		l.queue = slices.Insert(l.queue, 0, r)
	} else {
		l.queue = append(l.queue, r)
	}
	t.waitReq = r
	m.waitMu.Unlock()

	var err error
	select {
	case <-r.granted:
	case <-t.canceled:
		err = t.Err()
	}
	m.waitMu.Lock()
	t.waitReq = nil
	if i := slices.Index(l.queue, r); i >= 0 {
		l.queue = slices.Delete(l.queue, i, i+1)
		m.grant(table, l)
	}
	m.waitMu.Unlock()
	return err
}

// TryLock takes a table lock only if that needs no waiting.
func (t *Txn) TryLock(table uint32, mode LockMode) bool {
	m := t.mgr
	m.waitMu.Lock()
	defer m.waitMu.Unlock()
	if t.held[table] >= mode {
		return true
	}
	l := m.locks[table]
	if l == nil {
		l = &tableLock{holders: map[*Txn]LockMode{}}
		m.locks[table] = l
	}
	if !l.free(t, mode) || len(l.queue) > 0 {
		return false
	}
	l.holders[t], t.held[table] = mode, mode
	return true
}

// free reports whether t can hold the lock beside the other holders.
func (l *tableLock) free(t *Txn, mode LockMode) bool {
	for h, hm := range l.holders {
		if h != t && conflict(hm, mode) {
			return false
		}
	}
	return true
}

func (m *Manager) grant(table uint32, l *tableLock) {
	for len(l.queue) > 0 && l.free(l.queue[0].t, l.queue[0].mode) {
		r := l.queue[0]
		l.queue = l.queue[1:]
		l.holders[r.t], r.t.held[table] = r.mode, r.mode
		close(r.granted)
	}
	if len(l.queue) == 0 && len(l.holders) == 0 {
		delete(m.locks, table)
	}
}

func (m *Manager) releaseLocks(t *Txn) {
	m.waitMu.Lock()
	defer m.waitMu.Unlock()
	for table := range t.held {
		l := m.locks[table]
		delete(l.holders, t)
		m.grant(table, l)
	}
	clear(t.held)
}

// Wait describes one blocked transaction, for sys_locks.
type Wait struct {
	Txid    uint64
	Table   uint32   // the table lock it waits for (with Mode), or
	Mode    LockMode // 0 when it waits for a row
	Holders []uint64 // the transactions in its way
}

// Waits lists the blocked transactions.
func (m *Manager) Waits() []Wait {
	m.waitMu.Lock()
	defer m.waitMu.Unlock()
	var out []Wait
	for t, on := range m.waitGraph() {
		w := Wait{Txid: t.ID}
		if t.waitReq != nil {
			w.Table, w.Mode = t.waitReq.table, t.waitReq.mode
		}
		for _, o := range on {
			w.Holders = append(w.Holders, o.ID)
		}
		slices.Sort(w.Holders)
		out = append(out, w)
	}
	slices.SortFunc(out, func(a, b Wait) int { return int(a.Txid) - int(b.Txid) })
	return out
}

// waitGraph maps each blocked transaction to those it waits for. The caller
// holds waitMu.
func (m *Manager) waitGraph() map[*Txn][]*Txn {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := map[*Txn][]*Txn{}
	for _, t := range m.active {
		if t.waitFor != 0 {
			if o := m.active[t.waitFor]; o != nil {
				g[t] = append(g[t], o)
			}
		}
	}
	for _, l := range m.locks {
		for i, r := range l.queue {
			for h, hm := range l.holders {
				if h != r.t && conflict(hm, r.mode) {
					g[r.t] = append(g[r.t], h)
				}
			}
			for _, ahead := range l.queue[:i] {
				if ahead.t != r.t && conflict(ahead.mode, r.mode) {
					g[r.t] = append(g[r.t], ahead.t)
				}
			}
		}
	}
	return g
}

func (m *Manager) detector(every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-tick.C:
			m.breakDeadlocks()
		}
	}
}

// breakDeadlocks cancels the youngest transaction of every cycle in the
// wait-for graph.
func (m *Manager) breakDeadlocks() int {
	m.waitMu.Lock()
	defer m.waitMu.Unlock()
	g := m.waitGraph()
	victims := 0
	for {
		cycle := findCycle(g)
		if cycle == nil {
			return victims
		}
		v := cycle[0]
		for _, t := range cycle {
			if t.ID > v.ID {
				v = t
			}
		}
		v.Cancel(errDeadlock)
		delete(g, v)
		victims++
	}
}

func findCycle(g map[*Txn][]*Txn) []*Txn {
	const (
		onPath = 1
		done   = 2
	)
	state := map[*Txn]int{}
	var path []*Txn
	var visit func(*Txn) []*Txn
	visit = func(t *Txn) []*Txn {
		state[t] = onPath
		path = append(path, t)
		for _, o := range g[t] {
			switch state[o] {
			case onPath:
				return path[slices.Index(path, o):]
			case 0:
				if c := visit(o); c != nil {
					return c
				}
			}
		}
		path = path[:len(path)-1]
		state[t] = done
		return nil
	}
	for t := range g {
		if state[t] == 0 {
			if c := visit(t); c != nil {
				return c
			}
		}
	}
	return nil
}
