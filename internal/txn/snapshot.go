package txn

import (
	"slices"

	"thoth/internal/storage"
)

// Snapshot says which transactions had finished at one moment: every id below
// Xmin had, no id from Xmax on had started, and Active lists those in
// progress in between.
type Snapshot struct {
	Xmin, Xmax uint64
	Active     []uint64 // sorted
}

// InProgress reports whether id had not finished when the snapshot was taken.
func (s *Snapshot) InProgress(id uint64) bool {
	if id < s.Xmin {
		return false
	}
	if id >= s.Xmax {
		return true
	}
	_, found := slices.BinarySearch(s.Active, id)
	return found
}

// VisibleIn applies the visibility rule to a tuple version. hint reports that
// the tuple lacks a hint bit that could be set now.
func (t *Txn) VisibleIn(s *Snapshot, tuple []byte) (visible, hint bool) {
	xmin, xmax := storage.TupleXmin(tuple), storage.TupleXmax(tuple)
	mask := storage.TupleInfomask(tuple)
	if xmin == t.ID {
		return xmax != t.ID, false
	}
	switch {
	case mask&storage.HintXminAborted != 0:
		return false, false
	case mask&storage.HintXminCommitted == 0:
		switch t.mgr.status.Get(xmin) {
		case InProgress:
			return false, false
		case Aborted:
			return false, true
		}
		hint = true
	}
	if s.InProgress(xmin) {
		return false, hint
	}
	switch {
	case xmax == 0 || mask&storage.HintXmaxAborted != 0:
		return true, hint
	case xmax == t.ID:
		return false, hint
	case mask&storage.HintXmaxCommitted == 0:
		switch t.mgr.status.Get(xmax) {
		case InProgress:
			return true, hint
		case Aborted:
			return true, true
		}
		hint = true
	}
	return s.InProgress(xmax), hint
}

// Visible applies the visibility rule with t's own snapshot.
func (t *Txn) Visible(tuple []byte) bool {
	v, _ := t.VisibleIn(t.Snapshot(), tuple)
	return v
}

// SetHints stores the statuses that are final in a tuple's infomask. The
// caller holds the page's write latch.
func (m *Manager) SetHints(tuple []byte) {
	old := storage.TupleInfomask(tuple)
	mask := old
	if mask&(storage.HintXminCommitted|storage.HintXminAborted) == 0 {
		switch m.status.Get(storage.TupleXmin(tuple)) {
		case Committed:
			mask |= storage.HintXminCommitted
		case Aborted:
			mask |= storage.HintXminAborted
		}
	}
	if x := storage.TupleXmax(tuple); x != 0 && mask&(storage.HintXmaxCommitted|storage.HintXmaxAborted) == 0 {
		switch m.status.Get(x) {
		case Committed:
			mask |= storage.HintXmaxCommitted
		case Aborted:
			mask |= storage.HintXmaxAborted
		}
	}
	if mask != old {
		storage.SetTupleInfomask(tuple, mask)
	}
}
