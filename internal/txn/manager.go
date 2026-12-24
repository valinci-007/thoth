package txn

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"thoth/internal/errs"
	"thoth/internal/wal"
)

// BootstrapID is the transaction that creates the catalog at init. It always
// counts as committed.
const BootstrapID = 1

// Txn is one transaction. Except where noted it belongs to one goroutine.
type Txn struct {
	ID  uint64
	mgr *Manager

	snap     *Snapshot
	snapXmin atomic.Uint64 // for the vacuum horizon; 0 = no snapshot yet

	onCommit, onAbort []func()
	locals            map[any]any
	logged            bool // its BEGIN record is written

	done     chan struct{} // closed when the transaction has ended
	cancelMu sync.Mutex
	cancelBy error
	canceled chan struct{} // closed when the transaction must give up

	held    map[uint32]LockMode // table locks, guarded by Manager.waitMu
	waitFor uint64              // transaction it waits for, guarded by Manager.waitMu
	waitReq *lockRequest        // table lock it waits for, guarded by Manager.waitMu
}

// TxnManager is the contract the engine relies on.
type TxnManager interface {
	Begin() *Txn
	Commit(t *Txn) error
	Abort(t *Txn) error
	Snapshot(t *Txn) Snapshot
}

// Manager hands out transaction ids and tracks who is active.
type Manager struct {
	status *StatusTable
	log    Log // nil without a WAL

	// commitGate is held shared from writing a COMMIT record until the
	// transaction is marked committed. Freeze takes it exclusively.
	commitGate sync.RWMutex

	mu     sync.Mutex
	next   uint64
	active map[uint64]*Txn

	waitMu sync.Mutex // table locks and wait relations; taken before mu
	locks  map[uint32]*tableLock

	stop     chan struct{}
	stopOnce sync.Once

	Commits, Aborts atomic.Uint64
}

// Log is the part of the write-ahead log that commits need.
type Log interface {
	wal.WAL
	FlushCommit(lsn wal.LSN, active int) error
}

// SetLog attaches the write-ahead log. Call before the manager is shared.
func (m *Manager) SetLog(l Log) { m.log = l }

// deadlockInterval is how often the detector looks for cycles.
const deadlockInterval = time.Second

// NewManager starts numbering at next and runs the deadlock detector until
// Close.
func NewManager(next uint64, status *StatusTable) *Manager {
	m := &Manager{status: status, next: next, active: map[uint64]*Txn{}, locks: map[uint32]*tableLock{}, stop: make(chan struct{})}
	go m.detector(deadlockInterval)
	return m
}

// Close stops the background work.
func (m *Manager) Close() { m.stopOnce.Do(func() { close(m.stop) }) }

// Status returns a transaction's status.
func (m *Manager) Status(id uint64) Status { return m.status.Get(id) }

// StatusTable exposes the table for checkpoints and recovery.
func (m *Manager) StatusTable() *StatusTable { return m.status }

// NextID is the id the next transaction will get.
func (m *Manager) NextID() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.next
}

// Begin starts a transaction.
func (m *Manager) Begin() *Txn {
	t := &Txn{mgr: m, done: make(chan struct{}), canceled: make(chan struct{}), held: map[uint32]LockMode{}}
	m.mu.Lock()
	t.ID = m.next
	m.next++
	m.active[t.ID] = t
	m.mu.Unlock()
	return t
}

// LogBegin writes t's BEGIN record. The access methods call it before t's
// first change; a transaction that only reads never touches the log.
func (t *Txn) LogBegin() error {
	if t.logged || t.mgr == nil || t.mgr.log == nil {
		return nil
	}
	_, err := t.mgr.log.Append(wal.Record{Type: wal.Begin, Txid: t.ID})
	t.logged = err == nil
	return err
}

// Commit makes t's changes durable, then visible to snapshots taken from now
// on. If the log cannot be written, t is aborted and the error returned.
func (m *Manager) Commit(t *Txn) error {
	if t.logged {
		m.commitGate.RLock()
		lsn, err := m.log.Append(wal.Record{Type: wal.Commit, Txid: t.ID})
		if err == nil {
			err = m.log.FlushCommit(lsn, m.activeCount())
		}
		if err != nil {
			m.commitGate.RUnlock()
			m.Abort(t)
			return err
		}
		m.mark(t, Committed)
		m.commitGate.RUnlock()
	} else {
		m.mark(t, Committed)
	}
	m.Commits.Add(1)
	m.cleanup(t, t.onCommit)
	return nil
}

// Abort ends t. Nothing is undone: its versions are invisible because it is
// marked aborted, and vacuum removes them later.
func (m *Manager) Abort(t *Txn) error {
	var err error
	if t.logged {
		_, err = m.log.Append(wal.Record{Type: wal.Abort, Txid: t.ID})
	}
	m.mark(t, Aborted)
	m.Aborts.Add(1)
	m.cleanup(t, t.onAbort)
	return err
}

func (m *Manager) activeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active)
}

func (m *Manager) mark(t *Txn, st Status) {
	m.mu.Lock()
	m.status.Set(t.ID, st)
	delete(m.active, t.ID)
	m.mu.Unlock()
}

func (m *Manager) cleanup(t *Txn, hooks []func()) {
	for _, f := range hooks { // e.g. the catalog cache, before the table locks go
		f()
	}
	m.releaseLocks(t)
	close(t.done)
}

// Freeze runs start while no commit is half done and returns the next
// transaction id and the active transactions of that moment.
func (m *Manager) Freeze(start func()) (uint64, []uint64) {
	m.commitGate.Lock()
	defer m.commitGate.Unlock()
	start()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.next, m.take().Active
}

// OnCommit registers work to run once t has committed, before its locks are
// released.
func (t *Txn) OnCommit(f func()) { t.onCommit = append(t.onCommit, f) }

// OnAbort registers work to run once t has aborted.
func (t *Txn) OnAbort(f func()) { t.onAbort = append(t.onAbort, f) }

// Local returns a value another package attached to t.
func (t *Txn) Local(key any) any { return t.locals[key] }

// SetLocal attaches a value to t.
func (t *Txn) SetLocal(key, val any) {
	if t.locals == nil {
		t.locals = map[any]any{}
	}
	t.locals[key] = val
}

func (m *Manager) take() Snapshot {
	s := Snapshot{Xmax: m.next, Xmin: m.next, Active: make([]uint64, 0, len(m.active))}
	for id := range m.active {
		s.Active = append(s.Active, id)
	}
	slices.Sort(s.Active)
	if len(s.Active) > 0 {
		s.Xmin = s.Active[0]
	}
	return s
}

// Snapshot returns t's snapshot, taking it on first use.
func (m *Manager) Snapshot(t *Txn) Snapshot { return *t.Snapshot() }

// Snapshot returns t's snapshot, taking it on first use.
func (t *Txn) Snapshot() *Snapshot {
	if t.snap == nil {
		t.mgr.mu.Lock()
		s := t.mgr.take()
		t.snapXmin.Store(s.Xmin)
		t.mgr.mu.Unlock()
		t.snap = &s
	}
	return t.snap
}

// Latest is a snapshot of this very moment. The catalog reads with it: DDL is
// serialized by a lock, so the newest committed state is what counts.
func (t *Txn) Latest() *Snapshot {
	t.mgr.mu.Lock()
	defer t.mgr.mu.Unlock()
	s := t.mgr.take()
	return &s
}

// Manager returns the manager t belongs to.
func (t *Txn) Manager() *Manager { return t.mgr }

// Horizon returns the oldest transaction id some snapshot may still consider
// unfinished. Versions deleted by a transaction committed before it are dead
// to everyone, now and later.
func (m *Manager) Horizon() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.next
	for id, t := range m.active {
		h = min(h, id)
		if x := t.snapXmin.Load(); x != 0 {
			h = min(h, x)
		}
	}
	return h
}

// ActiveIDs lists the transactions in progress.
func (m *Manager) ActiveIDs() []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.take().Active
}

// Cancel makes t fail with err at its next wait or check.
func (t *Txn) Cancel(err error) {
	t.cancelMu.Lock()
	defer t.cancelMu.Unlock()
	if t.cancelBy == nil {
		t.cancelBy = err
		close(t.canceled)
	}
}

// Err returns the reason t was canceled, if it was.
func (t *Txn) Err() error {
	select {
	case <-t.canceled:
		t.cancelMu.Lock()
		defer t.cancelMu.Unlock()
		return t.cancelBy
	default:
		return nil
	}
}

// WaitFor blocks until transaction id has ended. It fails if t is canceled,
// for example as a deadlock victim. The caller holds no page latch.
func (t *Txn) WaitFor(id uint64) error {
	m := t.mgr
	m.mu.Lock()
	other := m.active[id]
	m.mu.Unlock()
	if other == nil {
		return t.Err()
	}
	m.waitMu.Lock()
	t.waitFor = id
	m.waitMu.Unlock()
	defer func() {
		m.waitMu.Lock()
		t.waitFor = 0
		m.waitMu.Unlock()
	}()
	select {
	case <-other.done:
		return nil
	case <-t.canceled:
		return t.Err()
	}
}

var errDeadlock = errs.New(errs.Deadlock, "deadlock detected; this transaction was rolled back")

var _ TxnManager = (*Manager)(nil)
