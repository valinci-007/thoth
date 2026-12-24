// Package txn holds transactions. Until milestone 6 it is a stand-in: one
// user at a time, every transaction counts as committed.
package txn

import (
	"thoth/internal/storage"
)

// BootstrapID is the transaction that creates the catalog at init.
const BootstrapID = 1

// Txn is one transaction.
type Txn struct {
	ID uint64
}

// Visible reports whether a tuple version is visible to t.
func Visible(t *Txn, tuple []byte) bool { return storage.TupleXmax(tuple) == 0 }
