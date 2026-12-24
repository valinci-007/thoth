// Package txn holds transactions. Until milestone 6 it is a stand-in: one
// user at a time, and changes cannot be rolled back.
package txn

import (
	"sync/atomic"

	"thoth/internal/storage"
)

// BootstrapID is the transaction that creates the catalog at init.
const BootstrapID = 1

// Txn is one transaction.
type Txn struct {
	ID       uint64
	onCommit []func()
	onAbort  []func()
}

// OnCommit registers work to run once the transaction has committed.
func (t *Txn) OnCommit(f func()) { t.onCommit = append(t.onCommit, f) }

// OnAbort registers work to run once the transaction has aborted.
func (t *Txn) OnAbort(f func()) { t.onAbort = append(t.onAbort, f) }

// Manager hands out transactions.
type Manager struct{ next atomic.Uint64 }

// NewManager starts numbering at next.
func NewManager(next uint64) *Manager {
	m := &Manager{}
	m.next.Store(next)
	return m
}

// Begin starts a transaction.
func (m *Manager) Begin() *Txn { return &Txn{ID: m.next.Add(1) - 1} }

// NextID is the id the next transaction will get.
func (m *Manager) NextID() uint64 { return m.next.Load() }

// Commit ends t successfully.
func (m *Manager) Commit(t *Txn) error { run(t.onCommit); return nil }

// Abort ends t.
func (m *Manager) Abort(t *Txn) error { run(t.onAbort); return nil }

func run(fs []func()) {
	for _, f := range fs {
		f()
	}
}

// Visible reports whether a tuple version is visible to t.
func Visible(t *Txn, tuple []byte) bool { return storage.TupleXmax(tuple) == 0 }
